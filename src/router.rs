//! Service 注册表与 target 路由.
//!
//! 设计原理：
//! - 路由表用 `ArcSwap` 发布：读路径（`route/route_name`）无锁，
//!   写路径只在创建动态 service 时复制整表；
//! - target 按路径边界匹配前缀，避免 `app` 误匹配 `application`；
//! - `names` 提供精确名字查找，供 `Logger` 门面路由动态名称；
//! - 每个 service 有自己的 writer/文件句柄/实例锁，动态创建受 `max_dynamic_services` 约束.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::engine::console::ConsoleSink;
use crate::engine::level::Level;
use crate::engine::runtime::{Logger, LoggerBuilder, Sink, SinkConfig};
use crate::engine::sink::{FileSink, FileSinkOptions};
use arc_swap::ArcSwap;

use crate::config::{FlareCompression, FlareRotation, ServiceConfig, UnknownTarget};
use crate::error::FlareError;
use crate::format::TextFormat;
use crate::guard::FlareGuard;
use crate::layer::FlareLayer;
use crate::level::FlareLevel;
use crate::lock::{acquire_instance_lock_owned, release_instance_lock, InstanceLock};
use crate::resource::FilePermit;
use crate::stats::FlareStats;

/// 进程级路由 generation 计数器.
///
/// 设计原因：线程内路由缓存只按 generation 判新旧；若每个 `Router` 都从 1 开始，同一线程上
/// 先后安装的两个 `Router` 会命中彼此留下的缓存，把事件路由到已卸载的旧 service。
/// 改为全局单调计数后，每次构造和每次发布都拿到唯一值，跨 `Router` 的缓存不会误命中.
static ROUTE_GENERATION: AtomicU64 = AtomicU64::new(1);

/// 进程级 Router 身份计数器.
///
/// 参数：无.
/// 返回值：进程内唯一的 RouterId.
/// 缓存和 service 绑定同时校验 RouterId 与路由 epoch，避免不同 Router 复用同一版本号.
static ROUTER_ID: AtomicU64 = AtomicU64::new(1);

/// 取下一个全局唯一的路由 generation.
///
/// 参数：无.
/// 返回值：进程内单调递增的 `u64`.
/// 这里用 `Relaxed` 只保证值唯一；发布顺序由不可变快照的 ArcSwap store 负责.
fn next_generation() -> u64 {
    ROUTE_GENERATION.fetch_add(1, Ordering::Relaxed)
}

/// 取下一个进程内唯一的 RouterId.
///
/// 参数：无.
/// 返回值：单调递增的 `u64`.
fn next_router_id() -> u64 {
    ROUTER_ID.fetch_add(1, Ordering::Relaxed)
}

/// 一次发布的路由快照.
///
/// 字段：`router_id/generation` 是缓存身份；`services` 是完整运行时列表，供 fork/shutdown 无锁枚举；
/// `routes` 是前缀路由；`names` 只存 service name；`targets` 只存 target alias；`fallback` 是默认落点.
/// 快照发布后不可变，读路径不需要同时读取多份独立原子状态.
pub(crate) struct RouteTable {
    pub(crate) router_id: u64,
    pub(crate) generation: u64,
    pub(crate) services: Vec<Arc<ServiceEntry>>,
    pub(crate) routes: Vec<(String, Arc<ServiceEntry>)>,
    pub(crate) names: HashMap<String, Arc<ServiceEntry>>,
    pub(crate) targets: HashMap<String, Arc<ServiceEntry>>,
    pub(crate) fallback: Option<Arc<ServiceEntry>>,
}

/// 在路由表中查找 target.
///
/// 参数：`table` 是当前路由表；`target` 是 tracing target.
/// 返回值：第一个前缀匹配或 fallback.
/// 匹配规则：完全相等，或 `target` 以 `prefix` 开头且剩余部分以 `.`/`::`/`/` 开始，
/// 防止 `app` 误匹配 `application`.
pub(crate) fn route_in(table: &RouteTable, target: &str) -> Option<Arc<ServiceEntry>> {
    for (prefix, service) in &table.routes {
        let matches = target == prefix
            || target.strip_prefix(prefix).is_some_and(|rest| {
                rest.starts_with('.') || rest.starts_with("::") || rest.starts_with('/')
            });
        if matches {
            return Some(Arc::clone(service));
        }
    }
    table.fallback.clone()
}

/// 动态 service 创建锁的 stripe 数量.
///
/// 不同名字的首次创建可以并行；同一 stripe 的极少数碰撞只会短暂串行，不会造成重复创建.
const BUILD_LOCK_STRIPES: usize = 64;

/// 按名字选择动态创建锁.
///
/// 参数：`name` 是 service 名；返回值：固定 stripe 下标.
fn build_lock_index(name: &str) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in name.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash as usize) % BUILD_LOCK_STRIPES
}

/// 动态构建关停屏障.
///
/// 字段：`state` 保存活跃构建数与 closing 标志；`ready` 在最后一个构建退出时唤醒关停线程.
/// 相比 `RwLock`，这里支持绝对 deadline，且关停不会无限期等待构建锁.
struct BuildGate {
    state: Mutex<BuildGateState>,
    ready: Condvar,
}

/// BuildGate 的可变状态.
///
/// 字段：`active` 是已进入构建临界区的线程数；`closing` 一旦置位不再接受新构建.
struct BuildGateState {
    active: usize,
    closing: bool,
}

/// 活跃动态构建的 RAII 令牌.
///
/// 字段：`gate` 指向共享屏障；Drop 时减少活跃数并唤醒等待者.
struct BuildGuard<'a> {
    gate: &'a BuildGate,
}

impl BuildGate {
    /// 创建空屏障；参数无.
    const fn new() -> Self {
        Self {
            state: Mutex::new(BuildGateState {
                active: 0,
                closing: false,
            }),
            ready: Condvar::new(),
        }
    }

    /// 进入动态构建临界区.
    ///
    /// 参数：无.
    /// 返回值：活跃令牌；关停已开始时返回配置错误.
    fn begin(&self) -> Result<BuildGuard<'_>, FlareError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.closing {
            return Err(FlareError::Config(
                "FlareGuard is shutting down; refusing to create a dynamic service".to_string(),
            ));
        }
        state.active = state.active.saturating_add(1);
        Ok(BuildGuard { gate: self })
    }

    /// 拒绝新构建并等待已有构建退出.
    ///
    /// 参数：`timeout` 是总等待预算.
    /// 返回值：所有构建在预算内退出为 true.
    /// `Instant + Duration::MAX` 在部分平台会溢出；此时退化为 24 小时绝对截止时间，
    /// 既不会 panic，也不会因为溢出直接放弃等待正在收尾的构建.
    fn close(&self, timeout: Duration) -> bool {
        let now = Instant::now();
        let deadline = now
            .checked_add(timeout)
            .unwrap_or_else(|| now + Duration::from_secs(24 * 60 * 60));
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.closing = true;
        while state.active != 0 {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, wait) = self
                .ready
                .wait_timeout(state, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = next;
            if wait.timed_out() && state.active != 0 {
                return false;
            }
        }
        true
    }
}

impl Drop for BuildGuard<'_> {
    /// 减少活跃构建数；参数/返回值：无.
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.active = state.active.saturating_sub(1);
        if state.active == 0 {
            self.gate.ready.notify_all();
        }
    }
}

/// Service 注册/路由核心.
///
/// 字段说明：`state` 原子发布完整路由快照；`dynamic` 仅用于构建期登记，不参与读路径/fork/shutdown；
/// `base_path/template/create_enabled/max_dynamic_services` 是动态创建策略；`closed/forked` 是生命周期状态；
/// `build_locks` 按名字分片创建锁；`build_gate` 提供可超时的关停屏障；`publish_lock` 串行化路由发布；
/// `reserved_builds/reserved_targets` 防止并发构建越过名额或重复 target；`paths` 是文件路径 owner 表；
/// `stats` 是 layer 计数.
pub(crate) struct Router {
    state: ArcSwap<RouteTable>,
    dynamic: Mutex<HashMap<String, Arc<ServiceEntry>>>,
    base_path: PathBuf,
    template: ServiceConfig,
    create_enabled: bool,
    max_dynamic_services: usize,
    closed: AtomicBool,
    forked: AtomicBool,
    build_locks: [Mutex<()>; BUILD_LOCK_STRIPES],
    build_gate: BuildGate,
    publish_lock: Mutex<()>,
    reserved_builds: Mutex<usize>,
    reserved_targets: Mutex<HashMap<String, String>>,
    paths: Mutex<PathRegistry>,
    /// 是否输出 JSON Lines；传给静态与动态 service 的引擎 logger，用于批量格式守卫.
    json_lines: bool,
    pub(crate) stats: Arc<FlareStats>,
}

impl Router {
    /// 在不可变快照的守卫生命周期内执行只读查询.
    ///
    /// 参数：`f` 接收当前快照；返回值：`f` 的结果.
    /// 热路径不能用 `snapshot()`/`load_full`：`load_full` 每次都会对快照强引用做一次原子加/减，
    /// 高并发 emit 时会争用同一个缓存行；`load` 守卫只在写者释放旧快照时参与引用计数.
    #[inline]
    pub(crate) fn with_table<R>(&self, f: impl FnOnce(&RouteTable) -> R) -> R {
        let table = self.state.load();
        f(&table)
    }

    /// 返回所有 service 快照.
    ///
    /// 参数：无；返回值：当前快照中的完整 service 列表.
    /// fork 与 shutdown 只读不可变快照，不触碰可能被继承锁占用的 `dynamic` Mutex.
    pub(crate) fn all_entries(&self) -> Vec<Arc<ServiceEntry>> {
        self.state.load_full().services.clone()
    }

    /// 是否至少存在一个 service.
    ///
    /// 参数：无；返回值：已发布路由快照是否非空.
    #[inline]
    pub(crate) fn has_services(&self) -> bool {
        let table = self.state.load();
        !table.services.is_empty()
    }

    /// 按精确名字/target 查找 service.
    ///
    /// 参数：`name` 是 service 名或 target；返回值：service name 优先，其次 target alias.
    /// 该接口用于显式句柄查找；动态创建必须使用 [`Self::find_name`]，不能把 target alias 当成已创建名称.
    pub(crate) fn find(&self, name: &str) -> Option<Arc<ServiceEntry>> {
        let table = self.state.load();
        table
            .names
            .get(name)
            .or_else(|| table.targets.get(name))
            .cloned()
    }

    /// 只按 service name 查找.
    ///
    /// 参数：`name` 是动态 service 名；返回值：已存在的同名 service.
    /// target alias 不参与判断，避免 `logger("shared")` 静默复用 target 为 shared 的其他 service.
    pub(crate) fn find_name(&self, name: &str) -> Option<Arc<ServiceEntry>> {
        self.state.load().names.get(name).cloned()
    }

    /// 返回仍可复用的同名 service.
    ///
    /// 参数：`name` 是 service 名.
    /// 返回值：不存在为 `None`；存在但正在移除/已关闭时返回明确的配置错误.
    fn find_active_name(&self, name: &str) -> Result<Option<Arc<ServiceEntry>>, FlareError> {
        let Some(entry) = self.find_name(name) else {
            return Ok(None);
        };
        if entry.is_active() {
            Ok(Some(entry))
        } else {
            Err(FlareError::Config(format!(
                "service {name:?} is being removed; retry after remove_service completes"
            )))
        }
    }

    /// 按名称按需创建 service.
    ///
    /// 参数：`name` 是 service 名.
    /// 返回值：新/已存在 service 或创建错误.
    /// 该操作会做文件系统工作，只能从显式生命周期 API 调用，不能出现在 `on_event`.
    pub(crate) fn ensure_service(&self, name: &str) -> Result<Arc<ServiceEntry>, FlareError> {
        if self.forked.load(Ordering::Acquire) {
            return Err(FlareError::Config(
                "cannot create a dynamic service in a forked child".to_string(),
            ));
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(FlareError::Config(
                "FlareGuard is shutting down; refusing to create a dynamic service".to_string(),
            ));
        }
        if let Some(entry) = self.find_active_name(name)? {
            return Ok(entry);
        }
        let mut config = self.template.clone();
        config.name = name.to_string();
        config.target = name.to_string();
        self.ensure_service_with_config(name, config)
    }

    /// 用显式配置按需创建 service.
    ///
    /// 参数：`name` 是 service 名；`config` 是覆盖配置.
    /// 返回值：service 或错误.
    /// 已存在时现有配置优先，supplied config 被忽略.
    /// 命中路径先做 lock-free `find`，只有真正创建时才进入按名字分片的 `build_locks`.
    pub(crate) fn ensure_service_with_config(
        &self,
        name: &str,
        mut config: ServiceConfig,
    ) -> Result<Arc<ServiceEntry>, FlareError> {
        if self.forked.load(Ordering::Acquire) {
            return Err(FlareError::Config(
                "cannot create a dynamic service in a forked child".to_string(),
            ));
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(FlareError::Config(
                "FlareGuard is shutting down; refusing to create a dynamic service".to_string(),
            ));
        }
        if let Some(entry) = self.find_active_name(name)? {
            return Ok(entry);
        }
        let _name_guard = self.build_locks[build_lock_index(name)]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _build_gate = self.build_gate.begin()?;
        if self.closed.load(Ordering::Acquire) {
            return Err(FlareError::Config(
                "FlareGuard is shutting down; refusing to create a dynamic service".to_string(),
            ));
        }
        // 双重检查：等待 stripe 锁期间，其他线程可能已经创建了同名 service，或开始移除.
        if let Some(entry) = self.find_active_name(name)? {
            return Ok(entry);
        }
        if !self.create_enabled {
            self.stats
                .service_creation_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(FlareError::Config(format!(
                "service {name:?} does not exist; set unknown_target(Create) and use FlareGuard::logger"
            )));
        }
        config.name = name.to_string();
        if let Err(error) = config.validate() {
            self.stats
                .service_creation_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        let path_keys = match self.reserve_service_paths(&config) {
            Ok(keys) => keys,
            Err(error) => {
                self.stats
                    .service_creation_failures
                    .fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };
        if let Err(error) = self.reserve_dynamic_slot(name, &config.target) {
            self.release_service_paths(&path_keys, name);
            self.stats
                .service_creation_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        let target = config.target.clone();
        let router_id = self.state.load().router_id;
        let entry = match build_service(&self.base_path, config, self.json_lines, router_id) {
            Ok(entry) => Arc::new(entry),
            Err(error) => {
                self.cancel_dynamic_slot(&target);
                self.release_service_paths(&path_keys, name);
                self.stats
                    .service_creation_failures
                    .fetch_add(1, Ordering::Relaxed);
                return Err(error);
            }
        };
        if let Err(error) = self.publish_dynamic(name, Arc::clone(&entry)) {
            // shutdown 已拒绝发布：entry 不会再被路由，但 writer 仍可能存活.先有界关闭并释放
            // 实例锁，再释放路径 owner，避免注册表永久持有 flock.
            entry.close_unpublished(Duration::from_secs(2));
            self.release_service_paths(&path_keys, name);
            self.stats
                .service_creation_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        Ok(entry)
    }

    /// 预留动态 service 的实际文件路径.
    ///
    /// 参数：`config` 是即将构建的 service 配置.
    /// 返回值：成功返回已插入的路径键；冲突返回配置错误.
    /// 与静态构建期校验共用同一 path identity 规则；动态名字不能通过不同 service 名绕过同 inode
    /// 双 writer 防护. 预留先于文件创建，失败由调用方释放.
    fn reserve_service_paths(&self, config: &ServiceConfig) -> Result<Vec<PathKeys>, FlareError> {
        let keys = service_path_keys(&self.base_path, config);
        if keys.is_empty() {
            return Ok(keys);
        }
        let mut paths = self
            .paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        paths
            .reserve(&keys, &config.name)
            .map_err(|(owner, path)| {
                FlareError::Config(format!(
                    "log path conflict: service {:?} path {:?} is already used by service {owner:?}",
                    config.name, path
                ))
            })?;
        Ok(keys)
    }

    /// 释放动态 service 预留但最终构建失败的路径.
    ///
    /// 参数：`keys` 是 [`Self::reserve_service_paths`] 返回的键；`owner` 是 service 名.
    fn release_service_paths(&self, keys: &[PathKeys], owner: &str) {
        if keys.is_empty() {
            return;
        }
        let mut paths = self
            .paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        paths.release(keys, owner);
    }

    /// 预留一个动态 service 名额和 target.
    ///
    /// 参数：`name` 是 service 名；`target` 是即将发布的 tracing target.
    /// 返回值：成功预留或达到上限/目标冲突.
    /// 预留和 `dynamic` 插入都在 `publish_lock` 下，避免不同名字并发创建时超过硬上限或发布重复 target.
    fn reserve_dynamic_slot(&self, name: &str, target: &str) -> Result<(), FlareError> {
        let _publish = self
            .publish_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut reserved = self
            .reserved_builds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let dynamic = self
            .dynamic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut reserved_targets = self
            .reserved_targets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let table = self.state.load();
        if table.targets.contains_key(target) {
            return Err(FlareError::Config(format!(
                "duplicate target: {target:?}; dynamic service {name:?} cannot reuse an existing target"
            )));
        }
        if reserved_targets.contains_key(target) {
            return Err(FlareError::Config(format!(
                "duplicate target: {target:?}; another dynamic service is being created"
            )));
        }
        if dynamic.len().saturating_add(*reserved) >= self.max_dynamic_services {
            return Err(FlareError::Config(format!(
                "dynamic service limit reached ({}); refusing to create {name:?}",
                self.max_dynamic_services
            )));
        }
        *reserved = reserved.saturating_add(1);
        reserved_targets.insert(target.to_string(), name.to_string());
        Ok(())
    }

    /// 发布已创建成功的动态 service，并释放预留名额.
    ///
    /// 参数：`name` 是 service 名；`entry` 是已启动的 service.
    /// 返回值：发布成功；关停已开始时拒绝发布并释放预留.
    fn publish_dynamic(&self, name: &str, entry: Arc<ServiceEntry>) -> Result<(), FlareError> {
        let _publish = self
            .publish_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.closed.load(Ordering::Acquire) {
            let mut reserved = self
                .reserved_builds
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *reserved = reserved.saturating_sub(1);
            self.reserved_targets
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&entry.target);
            return Err(FlareError::Config(
                "FlareGuard is shutting down; refusing to publish a dynamic service".to_string(),
            ));
        }
        {
            let mut reserved = self
                .reserved_builds
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *reserved = reserved.saturating_sub(1);
        }
        {
            let mut dynamic = self
                .dynamic
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            dynamic.insert(name.to_string(), Arc::clone(&entry));
        }
        self.reserved_targets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&entry.target);
        self.publish_route(entry);
        Ok(())
    }

    /// 创建失败时释放动态名额和 target 预留.
    ///
    /// 参数：`target` 是构建前预留的 target；返回值：无.
    fn cancel_dynamic_slot(&self, target: &str) {
        let _publish = self
            .publish_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut reserved = self
            .reserved_builds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *reserved = reserved.saturating_sub(1);
        self.reserved_targets
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(target);
    }

    /// 把新 service 发布到完整路由快照.
    ///
    /// 参数：`entry` 是新建 service；返回值：无.
    /// 快照包含 service 列表、name/target 索引和新 epoch，ArcSwap 一次发布，缓存不会观察到分叉状态.
    fn publish_route(&self, entry: Arc<ServiceEntry>) {
        let table = self.state.load_full();
        let mut services = table.services.clone();
        services.push(Arc::clone(&entry));
        let mut routes = table.routes.clone();
        routes.push((entry.target.clone(), Arc::clone(&entry)));
        routes.sort_by_key(|(prefix, _)| std::cmp::Reverse(prefix.len()));
        let mut names = table.names.clone();
        names.insert(entry.name.clone(), Arc::clone(&entry));
        let mut targets = table.targets.clone();
        targets.insert(entry.target.clone(), Arc::clone(&entry));
        self.state.store(Arc::new(RouteTable {
            router_id: table.router_id,
            generation: next_generation(),
            services,
            routes,
            names,
            targets,
            fallback: table.fallback.clone(),
        }));
    }

    /// 按名称路由（测试辅助）.
    ///
    /// 参数：`name` 是 service 名/target；返回值：与 layer 相同的 name→target→prefix 顺序.
    #[cfg(test)]
    pub(crate) fn route_name(&self, name: &str) -> Option<Arc<ServiceEntry>> {
        let table = self.state.load();
        table
            .names
            .get(name)
            .or_else(|| table.targets.get(name))
            .cloned()
            .or_else(|| route_in(&table, name))
    }

    /// 移除一个动态 service.
    ///
    /// 参数：`name` 是动态 service 名；`timeout` 是 close 预算.
    /// 返回值：`Ok(false)` 表示不存在或 writer 关闭超时；`Ok(true)` 表示路由已移除且 writer 已关闭；
    /// 静态 service 返回配置错误.
    /// 生命周期顺序：在同一 name 构建锁内发布 `Closing`，再关闭 writer，最后在发布锁内摘除路由并释放
    /// 路径 owner/实例锁。这样 ensure 不会在 close 窗口复用已关闭 service，超时后也可重试.
    pub(crate) fn remove_dynamic(&self, name: &str, timeout: Duration) -> Result<bool, FlareError> {
        if self.forked.load(Ordering::Acquire) {
            return Err(FlareError::Config(
                "cannot remove a dynamic service in a forked child".to_string(),
            ));
        }
        let name_guard = self.build_locks[build_lock_index(name)]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = self
            .dynamic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(name)
            .cloned();
        let Some(entry) = entry else {
            // 名字存在但不在动态表：静态 service 不允许 remove，必须明确报错而不是伪装成不存在.
            return if self.find_name(name).is_some() {
                Err(FlareError::Config(format!(
                    "service {name:?} is static and cannot be removed"
                )))
            } else {
                Ok(false)
            };
        };
        {
            let _publish = self
                .publish_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let dynamic = self
                .dynamic
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !dynamic
                .get(name)
                .is_some_and(|current| Arc::ptr_eq(current, &entry))
            {
                return Ok(false);
            }
            match entry.state() {
                ServiceState::Active => {
                    entry.mark_closing();
                }
                ServiceState::Closing => {}
                ServiceState::Closed => return Ok(false),
            }
        }
        // 关闭 writer 不持有构建锁/发布锁，避免慢 sink 阻塞其他名字的创建；同一名字的 ensure 会
        // 因 Closing 状态得到明确错误，而不是拿到已关闭 entry.
        drop(name_guard);
        if !entry.logger.close(timeout) {
            return Ok(false);
        }

        let _name_guard = self.build_locks[build_lock_index(name)]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _publish = self
            .publish_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut dynamic = self
            .dynamic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !dynamic
            .get(name)
            .is_some_and(|current| Arc::ptr_eq(current, &entry))
        {
            return Ok(false);
        }
        dynamic.remove(name);
        let table = self.state.load_full();
        let services: Vec<_> = table
            .services
            .iter()
            .filter(|service| !Arc::ptr_eq(service, &entry))
            .cloned()
            .collect();
        let routes: Vec<_> = table
            .routes
            .iter()
            .filter(|(_, service)| !Arc::ptr_eq(service, &entry))
            .cloned()
            .collect();
        let mut names = table.names.clone();
        if names
            .get(name)
            .is_some_and(|service| Arc::ptr_eq(service, &entry))
        {
            names.remove(name);
        }
        let mut targets = table.targets.clone();
        if targets
            .get(&entry.target)
            .is_some_and(|service| Arc::ptr_eq(service, &entry))
        {
            targets.remove(&entry.target);
        }
        entry.mark_closed();
        self.state.store(Arc::new(RouteTable {
            router_id: table.router_id,
            generation: next_generation(),
            services,
            routes,
            names,
            targets,
            fallback: table.fallback.clone(),
        }));
        // 名字已从快照摘除，且仍持有 name 构建锁：新的同名 ensure 会等这里释放路径 owner 后再构建，
        // 不会看到“路由已删除但路径仍被旧 owner 占用”的中间态.
        entry.release_lock();
        self.release_service_paths(&entry.path_keys, &entry.name);
        Ok(true)
    }

    /// 返回 layer 统计数据.
    ///
    /// 参数：无；返回值：共享 `Arc<FlareStats>`.
    pub(crate) fn stats(&self) -> Arc<FlareStats> {
        Arc::clone(&self.stats)
    }

    /// 返回共享统计数据引用，避免热路径 clone `Arc`.
    ///
    /// 参数：无；返回值：借用；调用方不能把引用带出 Router 生命周期.
    #[inline]
    pub(crate) fn stats_ref(&self) -> &Arc<FlareStats> {
        &self.stats
    }

    /// 返回构建时固定的绝对日志根目录（测试辅助）.
    #[cfg(test)]
    pub(crate) fn base_path(&self) -> &Path {
        &self.base_path
    }

    /// 标记 router 进入关停，拒绝新的动态 service.
    ///
    /// 参数：`timeout` 是等待在途构建的总预算.
    /// 返回值：所有在途构建在预算内退出为 true.
    /// 先在发布锁内置 closed，再等待构建屏障；迟到的构建会在发布前看到 closed 并退出.
    pub(crate) fn mark_closed(&self, timeout: Duration) -> bool {
        if self.forked.load(Ordering::Acquire) {
            self.closed.store(true, Ordering::Release);
            crate::logger::clear_all_bindings();
            return true;
        }
        {
            let _publish = self
                .publish_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.closed.store(true, Ordering::Release);
        }
        crate::logger::clear_all_bindings();
        self.build_gate.close(timeout)
    }

    /// fork 子进程：丢弃继承的 router 状态.
    ///
    /// 参数：无；返回值：无.
    /// 先设置 forked/closed，再关闭继承锁、让每个 service 丢弃句柄；不释放父进程的实例锁.
    pub(crate) fn discard_after_fork(&self) {
        // 子进程是单线程的，锁可能被子进程中不存在的线程持有；先设置标志再拿任何锁，
        // 并使用无锁回退路径.
        self.forked.store(true, Ordering::Release);
        self.closed.store(true, Ordering::Release);
        crate::lock::close_all_after_fork();
        for entry in self.all_entries() {
            entry.discard_after_fork();
        }
    }
}

/// 一个已配置 service 的运行时条目.
///
/// 字段：`name/target/level` 是路由与阈值；`logger` 是引擎句柄；`backtrace_on_error` 是错误堆栈开关
/// ；`lock/lock_path` 是实例锁；`discarded/lock_released` 防止 fork 后或重复关停时误释放父进程锁.
pub(crate) struct ServiceEntry {
    /// service 名.
    pub(crate) name: String,
    /// tracing target/前缀.
    pub(crate) target: String,
    /// 阈值.
    pub(crate) level: FlareLevel,
    /// 引擎 logger 句柄.
    pub(crate) logger: Logger,
    /// 是否为 ERROR/CRITICAL 捕获堆栈.
    pub(crate) backtrace_on_error: bool,
    /// 实例锁（可选）.
    lock: Option<Arc<InstanceLock>>,
    /// 本 service 预留的路径身份键；动态移除时用于释放 owner 表.
    path_keys: Vec<PathKeys>,
    /// 生命周期状态：Active / Closing / Closed.
    state: AtomicU8,
    /// 锁文件路径（可选）.
    lock_path: Option<std::path::PathBuf>,
    /// fork 后是否已丢弃.
    discarded: AtomicBool,
    /// 是否已经释放过锁租约，防止重复释放.
    lock_released: AtomicBool,
}

/// service 生命周期状态.
///
/// 变体：`Active` 可路由/可复用；`Closing` 已被 remove 选中，拒绝新 ensure；`Closed` 已关闭并
/// 从路由表摘除.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum ServiceState {
    /// 正常服务.
    Active = 0,
    /// 正在移除.
    Closing = 1,
    /// 已移除.
    Closed = 2,
}

impl ServiceState {
    /// 从原子值还原；未知值按 Closing 处理，保守拒绝复用.
    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Active,
            1 => Self::Closing,
            _ => Self::Closed,
        }
    }
}

impl ServiceEntry {
    /// 返回当前生命周期状态.
    fn state(&self) -> ServiceState {
        ServiceState::from_u8(self.state.load(Ordering::Acquire))
    }

    /// 是否仍可作为 ensure 的结果.
    pub(crate) fn is_active(&self) -> bool {
        self.state() == ServiceState::Active
    }

    /// 标记为正在移除.
    ///
    /// 参数：无；返回值：本次是否从 Active 成功转为 Closing.
    fn mark_closing(&self) -> bool {
        self.state
            .compare_exchange(
                ServiceState::Active as u8,
                ServiceState::Closing as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// 标记为已关闭.
    fn mark_closed(&self) {
        self.state
            .store(ServiceState::Closed as u8, Ordering::Release);
    }

    ///
    /// 参数：`level` 是 tracing 五级；返回值：是否可能被该 service 接受.
    /// 特殊处理 CRITICAL：CRITICAL 事件到达时是 ERROR，阈值也是 CRITICAL 时必须先放行，等`on_event`
    /// 读取`flare_level` 字段后再最终判断.
    pub(crate) fn enabled_for(&self, level: tracing::Level) -> bool {
        let flare = FlareLevel::from_tracing(level);
        if self.level == FlareLevel::Critical && flare == FlareLevel::Error {
            return self.logger.enabled(FlareLevel::Critical.core());
        }
        flare >= self.level && self.logger.enabled(flare.core())
    }

    /// 在收集字段后做最终级别判断.
    ///
    /// 参数：`level` 是原始 Flare 级别；`critical` 表示 `flare_level` 字段是否为 CRITICAL.
    /// 返回值：实际级别是否达到阈值.
    pub(crate) fn accepts_event(&self, level: FlareLevel, critical: bool) -> bool {
        let actual = if critical {
            FlareLevel::Critical
        } else {
            level
        };
        actual >= self.level
    }

    /// fork 子进程：丢弃句柄但不解锁父进程.
    ///
    /// 参数：无；返回值：无.
    pub(crate) fn discard_after_fork(&self) {
        self.discarded.store(true, Ordering::Release);
        self.logger.discard_after_fork();
        if let Some(lock) = &self.lock {
            lock.close_after_fork();
        }
    }

    /// 释放实例锁租约（幂等）.
    ///
    /// 参数：无；返回值：无.
    /// 如果 writer 仍可能写文件或已 fork/已释放，则保留锁，避免另一个进程并发写同一文件.
    pub(crate) fn release_lock(&self) {
        if self.discarded.load(Ordering::Acquire) {
            return;
        }
        if self.logger.alive() && !self.logger.is_stopped() {
            return;
        }
        if self.lock_released.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(path) = &self.lock_path {
            release_instance_lock(path);
        }
    }

    /// 关闭一个尚未发布或即将被丢弃的 service，并释放实例锁.
    ///
    /// 参数：`timeout` 是等待 writer 退出的预算.
    /// 返回值：无.
    /// 用于 `publish_dynamic` 被 shutdown 拒绝等“entry 不会再被路由”的路径；这些路径如果只 drop
    /// `Arc`，writer 退出前 `release_lock` 会跳过，导致注册表永久持有 flock.
    pub(crate) fn close_unpublished(&self, timeout: Duration) {
        if self.logger.alive() {
            let _ = self.logger.close_with_report(timeout);
        }
        self.release_lock();
    }
}

impl Drop for ServiceEntry {
    /// drop 时关闭残留 writer 并释放实例锁.
    ///
    /// 参数：`self`；返回值：无.
    /// 幂等；正常关停已停止 writer 时不会阻塞。对未显式 close 就失去最后一个引用的 entry，
    /// 这里做最后一次有界收尾，避免 writer 存活期间 `release_lock` 跳过而永久占用 flock.
    fn drop(&mut self) {
        if self.logger.alive() && !self.logger.is_stopped() {
            let _ = self.logger.close_with_report(Duration::from_secs(2));
        }
        self.release_lock();
    }
}

/// 文件路径的冲突比较键.
///
/// 字段：`path` 总是存在，是规范化绝对路径；`inode` 只在该路径当前存在且平台是 Unix 时有值.
/// 两个键必须同时登记：只用 inode 会让“构建时不存在、运行期已存在”的同一路径得到不同身份，
/// 从而漏掉动态 service 与静态 service 的双 writer 冲突.
#[derive(Clone, Debug, Eq, PartialEq)]
struct PathKeys {
    /// 规范化绝对路径；Windows 额外转小写，避免 `App.LOG`/`app.log` 大小写冲突.
    path: PathBuf,
    /// Unix 设备/inode；用于识别 hardlink/symlink 指向的同一对象.
    #[cfg_attr(not(unix), allow(dead_code))]
    inode: Option<(u64, u64)>,
}

/// 文件路径 owner 表.
///
/// 字段：`paths` 是规范路径索引；`inodes` 是 Unix inode 索引.
/// 两者都必须检查：路径索引覆盖“同一路径不同时间是否存在”，inode 索引覆盖 hardlink/symlink
/// 别名.
#[derive(Default)]
struct PathRegistry {
    paths: HashMap<PathBuf, String>,
    inodes: HashMap<(u64, u64), String>,
}

impl PathRegistry {
    /// 检查一组路径键是否已被其他 service 占用.
    ///
    /// 参数：`keys` 是待预留路径；返回值：冲突时的 owner 与展示用路径.
    fn conflict(&self, keys: &[PathKeys]) -> Option<(String, PathBuf)> {
        for key in keys {
            if let Some(owner) = self.paths.get(&key.path) {
                return Some((owner.clone(), key.path.clone()));
            }
            if let Some(inode) = key.inode {
                if let Some(owner) = self.inodes.get(&inode) {
                    return Some((owner.clone(), key.path.clone()));
                }
            }
        }
        None
    }

    /// 原子地检查并登记一组路径键.
    ///
    /// 参数：`keys` 是路径键；`owner` 是 service 名.
    /// 返回值：冲突返回 `(owner, path)`，否则写入两个索引.
    fn reserve(&mut self, keys: &[PathKeys], owner: &str) -> Result<(), (String, PathBuf)> {
        if let Some(conflict) = self.conflict(keys) {
            return Err(conflict);
        }
        for key in keys {
            self.paths.insert(key.path.clone(), owner.to_string());
            if let Some(inode) = key.inode {
                self.inodes.insert(inode, owner.to_string());
            }
        }
        Ok(())
    }

    /// 释放一组路径键；只删除仍属于该 owner 的条目.
    ///
    /// 参数：`keys` 是预留时返回的键；`owner` 是 service 名.
    fn release(&mut self, keys: &[PathKeys], owner: &str) {
        for key in keys {
            if self
                .paths
                .get(&key.path)
                .is_some_and(|current| current == owner)
            {
                self.paths.remove(&key.path);
            }
            if let Some(inode) = key.inode {
                if self
                    .inodes
                    .get(&inode)
                    .is_some_and(|current| current == owner)
                {
                    self.inodes.remove(&inode);
                }
            }
        }
    }
}

/// 把路径转成冲突比较键.
///
/// 参数：`path` 是配置推导出的文件路径.
/// 返回值：规范绝对路径 + 可选的 Unix inode.
/// 规范化必须优先于存在性判断，否则同一路径在文件创建前后会得到不同键.
fn path_keys(path: &Path) -> PathKeys {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path))
    };
    let resolved = std::fs::canonicalize(path).or_else(|_| {
        let parent = path.parent().unwrap_or_else(|| Path::new(""));
        let file_name = path.file_name().map(PathBuf::from).unwrap_or_default();
        std::fs::canonicalize(parent).map(|parent| {
            if file_name.as_os_str().is_empty() {
                parent
            } else {
                parent.join(file_name)
            }
        })
    });
    let mut resolved = resolved.unwrap_or(absolute);
    #[cfg(windows)]
    {
        resolved = PathBuf::from(resolved.to_string_lossy().to_lowercase());
    }
    let inode = {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            std::fs::metadata(path)
                .ok()
                .map(|metadata| (metadata.dev(), metadata.ino()))
        }
        #[cfg(not(unix))]
        {
            None
        }
    };
    PathKeys {
        path: resolved,
        inode,
    }
}

/// 返回一个 service 实际会占用的文件路径键.
///
/// 参数：`base_path` 根目录；`config` 是 service 配置.
/// 返回值：所有 shard 的 log/error 路径身份键；`files=false` 时为空.
fn service_path_keys(base_path: &Path, config: &ServiceConfig) -> Vec<PathKeys> {
    if !config.files {
        return Vec::new();
    }
    let shards = config.shards.max(1);
    let mut keys = Vec::with_capacity(shards * 2);
    for shard in 0..shards {
        keys.push(path_keys(&config.log_path_for_shard(base_path, shard)));
        keys.push(path_keys(
            &config.error_log_path_for_shard(base_path, shard),
        ));
    }
    keys
}

/// 校验所有静态 service 的实际文件路径互不冲突.
///
/// 参数：`base_path` 是日志根目录；`configs` 是本次构建会创建文件的 service 配置.
/// 返回值：无冲突时返回路径 owner 表；冲突返回 `FlareError::Config`.
/// 必须比较“解析后的 log/error 路径 × shard”，不能只比较 service 名/target:
/// `name_as_folder(false)` 时 `app` 的错误文件与 `app_error` 的常规文件可能是同一路径；两个 writer
/// 会各自持有 fd、轮转状态并互相 rename，属于构建期即可判定的数据损坏.
/// 校验放在任何 `build_service` 之前，失败不会创建目录/文件/writer.
fn validate_unique_log_paths(
    base_path: &Path,
    configs: &[&ServiceConfig],
) -> Result<PathRegistry, FlareError> {
    let mut registry = PathRegistry::default();
    for config in configs {
        let shards = config.shards.max(1);
        for shard in 0..shards {
            let paths = [
                ("log", config.log_path_for_shard(base_path, shard)),
                ("error", config.error_log_path_for_shard(base_path, shard)),
            ];
            for (kind, path) in paths {
                let key = path_keys(&path);
                if let Err((owner, _conflict_path)) = registry.reserve(&[key], &config.name) {
                    return Err(FlareError::Config(format!(
                        "log path conflict: service {:?} {kind} path {} is also used by service {:?}",
                        config.name,
                        path.display(),
                        owner
                    )));
                }
            }
        }
    }
    Ok(registry)
}

/// 构建 router、layer 与 guard.
///
/// 参数：`base_path` 根目录；`format` 编译后的文本格式；`default` fallback/模板 service；`services`
/// 显式 service；`unknown_target` 未匹配策略；`max_dynamic_services` 动态上限；`json_lines` 是否
/// JSON 输出.
/// 返回值：`(FlareLayer, FlareGuard)` 或配置/构建错误.
/// 实现先校验全部名字/target/配置，再启动 writer；中途失败会清理已创建 runtime 和锁.
pub(crate) fn build(
    base_path: PathBuf,
    format: TextFormat,
    default: ServiceConfig,
    services: Vec<ServiceConfig>,
    unknown_target: UnknownTarget,
    max_dynamic_services: usize,
    json_lines: bool,
) -> Result<(FlareLayer, FlareGuard), FlareError> {
    // 路径身份、实例锁和 sink 打开必须共享同一个绝对根目录.相对路径会在 build 后随 chdir
    // 改变解析结果，导致校验/锁/实际写入目录不一致.
    let base_path = std::path::absolute(&base_path).unwrap_or(base_path);
    let hard_limit = crate::config::MAX_DYNAMIC_SERVICES_HARD;
    if max_dynamic_services > hard_limit {
        return Err(FlareError::Config(format!(
            "max_dynamic_services {max_dynamic_services} exceeds hard limit {hard_limit}; split into multiple Routers"
        )));
    }
    for service in &services {
        service.validate()?;
    }
    if services.is_empty() && unknown_target == UnknownTarget::Drop {
        return Err(FlareError::Config(
            "unknown_target=Drop requires at least one configured service".to_string(),
        ));
    }
    let template = default.clone();
    if unknown_target == UnknownTarget::Create {
        // fallback service 同时充当按需创建 service 的模板.
        default.validate()?;
    }

    // 先校验所有名字/target，再创建 runtime；避免为一个最终会失败的配置打开文件、启动 writer.
    let mut seen_names = std::collections::HashSet::new();
    let mut seen_targets = std::collections::HashSet::new();
    let fallback_config = match unknown_target {
        UnknownTarget::Fallback => {
            default.validate()?;
            seen_names.insert(default.name.clone());
            seen_targets.insert(default.target.clone());
            Some(default)
        }
        UnknownTarget::Drop | UnknownTarget::Create => None,
    };
    for service in &services {
        if !seen_names.insert(service.name.clone()) {
            return Err(FlareError::Config(format!(
                "duplicate service name: {:?}",
                service.name
            )));
        }
        if !seen_targets.insert(service.target.clone()) {
            return Err(FlareError::Config(format!(
                "duplicate target: {:?}",
                service.target
            )));
        }
    }
    // 路径冲突必须在创建任何目录/文件/writer 之前拒绝；否则修复配置重试时可能已经留下
    // 两套 writer 交错写过的数据.
    let mut path_configs: Vec<&ServiceConfig> = services.iter().collect();
    if let Some(fallback) = fallback_config.as_ref() {
        path_configs.push(fallback);
    }
    let reserved_paths = validate_unique_log_paths(&base_path, &path_configs)?;

    let router_id = next_router_id();
    let mut entries = Vec::with_capacity(services.len() + usize::from(fallback_config.is_some()));
    let fallback = match fallback_config {
        Some(config) => {
            let entry = build_service(&base_path, config, json_lines, router_id)?;
            let entry = Arc::new(entry);
            entries.push(Arc::clone(&entry));
            Some(entry)
        }
        None => None,
    };
    let mut routes = Vec::with_capacity(services.len());
    for service in services {
        let entry = match build_service(&base_path, service, json_lines, router_id) {
            Ok(entry) => Arc::new(entry),
            Err(error) => {
                // 后续 service 失败时，前面的 runtime 和实例锁已经创建.返回配置错误前必须关闭
                // 它们并释放锁；否则失败的构建会泄漏 writer 线程和锁租约.
                cleanup_entries(&entries);
                return Err(error);
            }
        };
        routes.push((entry.target.clone(), Arc::clone(&entry)));
        entries.push(entry);
    }
    routes.sort_by_key(|(prefix, _)| std::cmp::Reverse(prefix.len()));
    let mut names = HashMap::with_capacity(entries.len());
    let mut targets = HashMap::with_capacity(entries.len());
    // service name 与 target alias 分表保存；route_name 中 name 优先，保持既有公共语义.
    for entry in &entries {
        names.insert(entry.name.clone(), Arc::clone(entry));
        targets.insert(entry.target.clone(), Arc::clone(entry));
    }

    let state = ArcSwap::from_pointee(RouteTable {
        router_id,
        generation: next_generation(),
        services: entries.clone(),
        routes,
        names,
        targets,
        fallback: fallback.clone(),
    });
    let router = Arc::new(Router {
        state,
        dynamic: Mutex::new(HashMap::new()),
        base_path,
        template,
        create_enabled: unknown_target == UnknownTarget::Create,
        max_dynamic_services,
        closed: AtomicBool::new(false),
        forked: AtomicBool::new(false),
        build_locks: std::array::from_fn(|_| Mutex::new(())),
        build_gate: BuildGate::new(),
        publish_lock: Mutex::new(()),
        reserved_builds: Mutex::new(0),
        reserved_targets: Mutex::new(HashMap::new()),
        paths: Mutex::new(reserved_paths),
        json_lines,
        stats: Arc::new(FlareStats::default()),
    });
    let layer = FlareLayer::new(Arc::clone(&router), format, json_lines);
    let guard = FlareGuard::new(Arc::clone(&router), Duration::from_secs(5));
    Ok((layer, guard))
}

/// 清理已创建但构建最终失败的 service.
///
/// 参数：`entries` 是已启动的 service.
/// 返回值：无.
/// 尽力 close writer 并在 writer 停止后释放锁，避免失败配置泄漏线程/句柄/锁租约.
fn cleanup_entries(entries: &[Arc<ServiceEntry>]) {
    for entry in entries {
        // 尽力而为：close 会 flush/关闭 sink 并停止 writer；`release_lock` 只在 writer 真正
        // 停止后才释放内核锁.
        let _ = entry.logger.close(Duration::from_secs(5));
        entry.release_lock();
    }
}

/// 构建单个 service 条目.
///
/// 参数：`base_path` 根目录；`config` service 配置；`json_lines` 是否 JSON 输出；`router_id` 是锁 owner.
/// 返回值：`ServiceEntry` 或配置/IO/锁错误.
/// 校验压缩必须有轮转；按需获取实例锁；失败时释放已获取的锁.
fn build_service(
    base_path: &std::path::Path,
    config: ServiceConfig,
    json_lines: bool,
    router_id: u64,
) -> Result<ServiceEntry, FlareError> {
    let rotation = config.rotation.to_core()?;
    if matches!(config.rotation, FlareRotation::Never) && config.compression.is_some() {
        return Err(FlareError::Config(format!(
            "service {:?}: compression has no effect without rotation",
            config.name
        )));
    }

    let shards = config.shards.max(1);
    let file_count = usize::from(config.instance_lock)
        + if config.files {
            shards
                .saturating_mul(2)
                .saturating_add(usize::from(config.compression.is_some()))
        } else {
            0
        };
    let file_permit = if file_count == 0 {
        None
    } else {
        Some(Arc::new(FilePermit::try_acquire(file_count).ok_or_else(
            || {
                FlareError::Config(format!(
                    "service {:?}: process log file descriptor limit reached ({file_count} requested)",
                    config.name
                ))
            },
        )?))
    };

    let path_keys = service_path_keys(base_path, &config);
    let lock_path = if config.instance_lock {
        let mut name = config.log_path(base_path).into_os_string();
        name.push(".lock");
        Some(std::path::PathBuf::from(name))
    } else {
        None
    };
    let lock = match &lock_path {
        Some(path) => Some(acquire_instance_lock_owned(path, router_id)?),
        None => None,
    };

    let result = build_service_logger(
        base_path,
        &config,
        rotation,
        json_lines,
        file_permit.clone(),
    );
    match result {
        Ok(logger) => Ok(ServiceEntry {
            name: config.name.clone(),
            target: config.target.clone(),
            level: config.level,
            logger,
            backtrace_on_error: config.backtrace_on_error,
            lock,
            path_keys,
            state: AtomicU8::new(ServiceState::Active as u8),
            lock_path,
            discarded: AtomicBool::new(false),
            lock_released: AtomicBool::new(false),
        }),
        Err(error) => {
            if let Some(path) = &lock_path {
                release_instance_lock(path);
            }
            Err(error)
        }
    }
}

/// 构建 service 的引擎 logger 与 sink.
///
/// 参数：`base_path` 根目录；`config` service 配置；`rotation` 已转换的轮转配置；`json_lines` 是否
/// JSON 输出.
/// 返回值：引擎 `Logger` 或构建错误.
/// 根据 files/console 创建普通/错误文件 sink 与控制台 sink，把级别区间、压缩、缓冲、限流等全部传入
/// 引擎构造器.
fn build_service_logger(
    base_path: &std::path::Path,
    config: &ServiceConfig,
    rotation: Option<crate::engine::rotation::Rotation>,
    json_lines: bool,
    file_permit: Option<Arc<FilePermit>>,
) -> Result<Logger, FlareError> {
    let shards = config.shards.max(1);
    let mut builder = LoggerBuilder::new(&config.name)
        .level(config.level.core())
        .queue_size(config.queue_size)
        .overflow(config.overflow.to_engine())
        .json_lines(json_lines)
        .shards(shards)
        .process_file_permit(file_permit);
    if let Some(rate) = config.rate_limit {
        builder = builder.rate_limit(rate);
    }
    if let Some(bytes) = config.max_queued_bytes {
        builder = builder.max_queued_bytes(bytes);
    }

    // 控制台 sink 可以被多个 shard 共享；它内部会串行化写入，避免多线程输出字符交错.
    let console: Option<Arc<dyn Sink>> = config
        .console
        .then(|| Arc::new(ConsoleSink::stderr()) as Arc<dyn Sink>);
    let mut shard_sinks = Vec::with_capacity(shards);
    for shard in 0..shards {
        let mut sinks = Vec::with_capacity(2 + if console.is_some() { 1 } else { 0 });
        if config.files {
            let normal_path = config.log_path_for_shard(base_path, shard);
            let error_path = config.error_log_path_for_shard(base_path, shard);
            let normal = FileSink::new(
                &normal_path,
                FileSinkOptions {
                    rotation: rotation.clone(),
                    min_level: None,
                    max_level: Some(Level::Error.as_i32()),
                    flush_each: config.flush_each,
                    buffer_size: config.file_buffer_size,
                    compression: config.compression.map(FlareCompression::to_engine),
                    sync_on_flush: config.sync_on_flush,
                    sync_each_batch: config.sync_each_batch,
                    follow_symlinks: config.follow_symlinks,
                    ..Default::default()
                },
            )
            .map_err(FlareError::Build)?;
            let error = FileSink::new(
                &error_path,
                FileSinkOptions {
                    rotation: rotation.clone(),
                    min_level: Some(Level::Error.as_i32()),
                    max_level: None,
                    flush_each: config.flush_each,
                    buffer_size: config.file_buffer_size,
                    compression: config.compression.map(FlareCompression::to_engine),
                    sync_on_flush: config.sync_on_flush,
                    sync_each_batch: config.sync_each_batch,
                    follow_symlinks: config.follow_symlinks,
                    ..Default::default()
                },
            )
            .map_err(FlareError::Build)?;
            sinks.push(SinkConfig::new("file", Arc::new(normal)).levels(None, Some(Level::Error)));
            sinks.push(SinkConfig::new("error", Arc::new(error)).levels(Some(Level::Error), None));
        }
        if let Some(console) = &console {
            sinks.push(SinkConfig::new("console", Arc::clone(console)));
        }
        shard_sinks.push(sinks);
    }

    builder
        .build_with_shard_sinks(shard_sinks)
        .map_err(|error| FlareError::Build(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::TextFormat;

    /// 验证 Unix 上同一 inode 的不同路径被视为同一文件.
    ///
    /// 参数：无；断言：hardlink 与 symlink 身份相同，防止词法路径绕过双 writer 防护.
    #[cfg(unix)]
    #[test]
    fn path_identity_detects_hardlinks_and_symlinks() {
        let dir = std::env::temp_dir().join(format!(
            "flare-router-inode-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let source = dir.join("source.log");
        std::fs::write(&source, b"x").unwrap();
        let hard = dir.join("hard.log");
        std::fs::hard_link(&source, &hard).unwrap();
        let soft = dir.join("soft.log");
        std::os::unix::fs::symlink(&source, &soft).unwrap();
        assert_eq!(path_keys(&source).inode, path_keys(&hard).inode);
        assert_eq!(path_keys(&source).inode, path_keys(&soft).inode);
        // 路径键也必须是同一规范目标，防止只靠 inode 才会漏掉“文件尚未创建”的时间窗.
        assert_eq!(path_keys(&source).path, path_keys(&soft).path);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证相对 base_path 在构建时固定为绝对路径.
    ///
    /// 参数：无.
    /// 断言：Router 保存的根目录是绝对路径，后续 chdir 不会改变写入/锁/身份判断.
    #[test]
    fn relative_base_path_is_frozen_to_absolute() {
        let template = ServiceConfig::new("flare")
            .target("flare")
            .rotation(FlareRotation::Never);
        let (_layer, guard) = build(
            PathBuf::from("relative-flare-test"),
            TextFormat::default(),
            template,
            Vec::new(),
            UnknownTarget::Fallback,
            1,
            false,
        )
        .unwrap();
        assert!(guard.router().base_path().is_absolute());
        drop(guard);
    }

    /// 验证 Closing service 不会被 ensure 复用.
    ///
    /// 参数：无.
    /// 断言：进入 Closing 后 ensure 返回明确错误；remove_service 仍能完成清理.
    #[test]
    fn closing_service_is_not_reused_by_ensure() {
        let dir = std::env::temp_dir().join(format!("flare-router-closing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let template = ServiceConfig::new("flare")
            .target("flare")
            .rotation(FlareRotation::Never);
        let (_layer, guard) = build(
            dir.clone(),
            TextFormat::default(),
            template,
            Vec::new(),
            UnknownTarget::Create,
            8,
            false,
        )
        .unwrap();
        let router = guard.router();
        let entry = router.ensure_service("closing").expect("dynamic service");
        entry.mark_closing();
        let error = match router.ensure_service("closing") {
            Ok(_) => panic!("closing service must not be reused"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("being removed"), "{error}");
        assert!(guard
            .remove_service("closing", Some(Duration::from_secs(2)))
            .unwrap());
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证未发布 entry 的有界关闭会归还实例锁.
    ///
    /// 参数：无.
    /// 断言：`close_unpublished` 后，另一个 owner 能立即获取同一锁文件.
    #[test]
    fn closing_unpublished_entry_releases_instance_lock() {
        let dir =
            std::env::temp_dir().join(format!("flare-router-unpublished-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut config = ServiceConfig::new("unpublished")
            .target("unpublished")
            .rotation(FlareRotation::Never);
        config.name_as_folder = false;
        config.instance_lock = true;
        let entry = build_service(&dir, config, false, 7).expect("service builds");
        let lock_path = entry.lock_path.clone().expect("instance lock path");
        entry.close_unpublished(Duration::from_secs(2));
        let second = acquire_instance_lock_owned(&lock_path, 8)
            .expect("unpublished entry must release its instance lock");
        release_instance_lock(&lock_path);
        drop(second);
        drop(entry);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证关停屏障在活跃构建存在时按预算超时，并在构建退出后完成.
    ///
    /// 参数：无；断言：短预算返回 false，不无限等待；释放 active guard 后 close 成功.
    #[test]
    fn build_gate_close_is_bounded_and_completes_after_active_build() {
        let gate = BuildGate::new();
        let active = gate.begin().expect("gate opens");
        assert!(!gate.close(Duration::from_millis(10)));
        drop(active);
        assert!(gate.close(Duration::from_secs(1)));
        assert!(gate.begin().is_err(), "closed gate must reject new builds");
    }

    /// 锁定精确 find 与前缀 route_in 的优先级：
    /// 动态 service 未创建前，app.child 路由到静态 app；创建后，精确键优先.
    #[test]
    fn exact_find_and_prefix_route_priority_is_stable() {
        let dir =
            std::env::temp_dir().join(format!("flare-router-priority-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let parent = ServiceConfig::new("app")
            .target("app")
            .rotation(FlareRotation::Never);
        let template = ServiceConfig::new("flare")
            .target("flare")
            .rotation(FlareRotation::Never);
        let (_layer, guard) = build(
            dir.clone(),
            TextFormat::default(),
            template,
            vec![parent],
            UnknownTarget::Create,
            8,
            false,
        )
        .unwrap();
        let router = guard.router();

        let parent_entry = router.find("app").expect("parent service");
        assert!(router.find("app.child").is_none());
        assert!(Arc::ptr_eq(
            &router.route_name("app.child").expect("prefix route"),
            &parent_entry
        ));

        let child = router.ensure_service("app.child").expect("dynamic child");
        assert!(router.find("app.child").is_some());
        assert!(Arc::ptr_eq(
            &router.route_name("app.child").expect("exact route"),
            &child
        ));

        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证文件创建前后同一路径仍被视为冲突.
    ///
    /// 参数：无.
    /// 断言：静态 `svc` 已写出 `svc_error.log` 后，动态 `svc_error` 的普通文件不能再复用该路径.
    /// 该用例覆盖“构建期 Path 键、运行期 Inode 键”混用导致的双 writer 缺口.
    #[test]
    fn rejects_dynamic_path_after_file_creation_changes_identity() {
        let dir = std::env::temp_dir().join(format!(
            "flare-router-mixed-identity-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut service = ServiceConfig::new("svc")
            .target("svc")
            .rotation(FlareRotation::Never);
        service.name_as_folder = false;
        let mut template = ServiceConfig::new("flare")
            .target("flare")
            .rotation(FlareRotation::Never);
        template.name_as_folder = false;
        let (_layer, guard) = build(
            dir.clone(),
            TextFormat::default(),
            template,
            vec![service],
            UnknownTarget::Create,
            8,
            false,
        )
        .unwrap();
        let router = guard.router();
        let entry = router.find("svc").expect("static service");
        assert!(entry.logger.log(Level::Error, "create error file"));
        assert!(entry.logger.flush(Duration::from_secs(2)));
        assert!(dir.join("svc_error.log").exists());

        let error = match router.ensure_service("svc_error") {
            Ok(_) => panic!("dynamic service must not share the static error file"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("log path conflict"), "{error}");

        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证构建期拒绝解析后路径冲突.
    ///
    /// 参数：无.
    /// 断言：`app` 的 error 文件与 `app_error` 的 log 文件同名时返回配置错误，且不创建文件.
    #[test]
    fn rejects_colliding_resolved_log_paths() {
        let dir =
            std::env::temp_dir().join(format!("flare-router-path-conflict-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let template = ServiceConfig::new("flare")
            .target("flare")
            .rotation(FlareRotation::Never);
        let first = ServiceConfig::new("app")
            .target("app")
            .name_as_folder(false)
            .rotation(FlareRotation::Never);
        let second = ServiceConfig::new("app_error")
            .target("app_error")
            .name_as_folder(false)
            .rotation(FlareRotation::Never);
        let result = build(
            dir.clone(),
            TextFormat::default(),
            template,
            vec![first, second],
            UnknownTarget::Drop,
            8,
            false,
        );
        match result {
            Ok(_) => panic!("colliding resolved paths must be rejected"),
            Err(error) => assert!(
                error.to_string().contains("log path conflict"),
                "unexpected error: {error}"
            ),
        }
        assert!(!dir.join("app.log").exists());
        assert!(!dir.join("app_error.log").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证动态 service 也不能与静态 service 解析到同一文件.
    ///
    /// 参数：无.
    /// 断言：`app_error` 动态创建被路径 owner 表拒绝，不会产生第二个 writer.
    #[test]
    fn dynamic_service_rejects_colliding_resolved_path() {
        let dir = std::env::temp_dir().join(format!(
            "flare-router-dynamic-path-conflict-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let template = ServiceConfig::new("flare")
            .target("flare")
            .name_as_folder(false)
            .rotation(FlareRotation::Never);
        let app = ServiceConfig::new("app")
            .target("app")
            .name_as_folder(false)
            .rotation(FlareRotation::Never);
        let (_layer, guard) = build(
            dir.clone(),
            TextFormat::default(),
            template,
            vec![app],
            UnknownTarget::Create,
            8,
            false,
        )
        .unwrap();
        let router = guard.router();
        let error = match router.ensure_service("app_error") {
            Ok(_) => panic!("dynamic colliding path must be rejected"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("log path conflict"),
            "unexpected error: {error}"
        );
        assert!(router.find("app_error").is_none());
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 验证 `has_services` 只读发布快照，不会阻塞在动态创建锁上.
    ///
    /// 参数：无.
    /// 断言：动态表为空时返回 false；另一线程仍持有 `dynamic` 锁时也必须立即返回；动态 service
    /// 发布后返回 true. 该测试防止热路径重新引入全局 Mutex.
    #[test]
    fn has_services_does_not_lock_dynamic_table() {
        let dir =
            std::env::temp_dir().join(format!("flare-router-has-services-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let template = ServiceConfig::new("flare")
            .target("flare")
            .rotation(FlareRotation::Never);
        let (_layer, guard) = build(
            dir.clone(),
            TextFormat::default(),
            template,
            Vec::new(),
            UnknownTarget::Create,
            8,
            false,
        )
        .unwrap();
        let router = guard.router();
        assert!(!router.has_services());

        let held = router
            .dynamic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (sender, receiver) = std::sync::mpsc::channel();
        let probe = Arc::clone(&router);
        let handle = std::thread::spawn(move || {
            let _ = sender.send(probe.has_services());
        });
        let observed = receiver.recv_timeout(Duration::from_secs(2));
        drop(held);
        assert!(
            !observed.expect("has_services blocked on the dynamic mutex"),
            "empty dynamic table must report no services"
        );
        handle.join().expect("probe thread");

        router.ensure_service("app.child").expect("dynamic child");
        assert!(router.has_services());

        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
