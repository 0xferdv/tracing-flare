//! 进程级运行时资源预算.
//!
//! 单个 Router 的队列、动态 service 和分片上限不能约束多个 Router 并存时的总资源.
//! 本模块用原子预约为 writer 线程与内置文件 sink 设置有界硬上限；槽位由 RAII 持有，构建失败、
//! writer 退出或 service drop 时自动归还.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// 全进程 Flare writer 线程上限.
///
/// 参数/返回值：无.
/// 该上限覆盖所有 Router 与分片，达到上限后新 service 构建失败，而不是继续创建线程.
pub(crate) const MAX_PROCESS_WRITER_THREADS: usize = 256;

/// 全进程内置文件 sink 的最大文件描述符预算.
///
/// 参数/返回值：无.
/// 每个 service 按 shard 的普通/错误文件、锁文件与可选压缩临时文件保守预留.
pub(crate) const MAX_PROCESS_LOG_FILES: usize = 4096;

/// 压缩任务可能额外占用的 fd 预留（8 个全局任务 × 2 fd）.
///
/// 压缩临时文件由后台线程打开，数量由全局压缩槽限制；服务构建时为这部分保留 headroom，
/// 保证“预留 + 压缩临时 fd”不超过总预算.
pub(crate) const COMPRESSION_FILE_HEADROOM: usize = 16;

/// 进程资源 epoch.
///
/// fork 子进程会把父进程的 permit 计数和 permit 对象一并复制；子进程重置预算后，继承 permit 的
/// Drop 不能再次减计数，否则会下溢并破坏新预算.每次 fork 后递增 epoch，permit 只在自己的
/// epoch 仍为当前值时归还.
static EPOCH: AtomicU64 = AtomicU64::new(1);
static WRITER_THREADS: AtomicUsize = AtomicUsize::new(0);
static LOG_FILES: AtomicUsize = AtomicUsize::new(0);

/// 返回当前资源 epoch.
pub(crate) fn epoch() -> u64 {
    EPOCH.load(Ordering::Acquire)
}

/// fork 子进程重置资源预算.
///
/// 参数：无；返回值：无.
/// 必须在子进程单线程阶段调用；继承 permit 因 epoch 不匹配而不再归还，避免下溢.
pub(crate) fn reset_after_fork() {
    EPOCH.fetch_add(1, Ordering::AcqRel);
    WRITER_THREADS.store(0, Ordering::Release);
    LOG_FILES.store(0, Ordering::Release);
}

/// 返回当前进程的日志文件预算.
///
/// 参数：无；返回值：`MAX_PROCESS_LOG_FILES` 与操作系统软限制（扣除进程自身占用）的较小值.
/// Unix 上读取 `RLIMIT_NOFILE`：容器/服务管理器常把 fd 软限压到 1024，固定的 4096 预算会让
/// 文件 sink 在打开时收到 EMFILE；这里预留 64 个 fd 给标准流、socket 与依赖库.
/// Windows 没有等价的统一软限制，继续使用常量.
pub(crate) fn file_limit() -> usize {
    #[cfg(unix)]
    {
        // SAFETY: `getrlimit` 只写入我们提供的、已按 `libc::rlimit` 布局初始化的结构体；
        // 调用失败时保持零值且不读取，内存安全不受影响.
        let mut limits = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) } == 0 {
            let reserve = 64usize;
            let soft = usize::try_from(limits.rlim_cur).unwrap_or(usize::MAX);
            return MAX_PROCESS_LOG_FILES.min(soft.saturating_sub(reserve));
        }
    }
    MAX_PROCESS_LOG_FILES
}

/// 进程级资源预算快照.
///
/// 字段：writer/files 是当前占用与有效上限；`compression_file_headroom` 是预留给后台压缩的 fd 数.
/// 用于健康检查回答“是否接近进程预算”，而不是只能从创建失败反推.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[non_exhaustive]
pub struct ProcessResources {
    /// 当前已占用的 writer 线程槽位.
    pub writer_threads: usize,
    /// 全进程 writer 线程硬上限.
    pub writer_thread_limit: usize,
    /// 当前已预留的日志文件 fd.
    pub log_files: usize,
    /// 日志文件 fd 有效上限（已结合操作系统软限制）.
    pub log_file_limit: usize,
    /// 为后台压缩临时文件预留的 fd 数.
    pub compression_file_headroom: usize,
}

/// 生成进程资源预算快照.
///
/// 参数：无；返回值：近似一致的当前占用与有效上限.
/// 读取均为 `Relaxed`，只用于观测，不参与预算判定.
pub(crate) fn snapshot() -> ProcessResources {
    ProcessResources {
        writer_threads: WRITER_THREADS.load(Ordering::Relaxed),
        writer_thread_limit: MAX_PROCESS_WRITER_THREADS,
        log_files: LOG_FILES.load(Ordering::Relaxed),
        log_file_limit: file_limit(),
        compression_file_headroom: COMPRESSION_FILE_HEADROOM,
    }
}

/// 一个 writer 线程槽位.
///
/// 字段：`epoch` 是申请时的资源 epoch.
/// 槽位在线程闭包存活期间持有；线程退出或 spawn 失败时自动归还.
pub(crate) struct WriterPermit {
    epoch: u64,
}

impl WriterPermit {
    /// 非阻塞申请 writer 槽位.
    ///
    /// 参数：无.
    /// 返回值：成功槽位；达到进程上限时 `None`.
    pub(crate) fn try_acquire() -> Option<Self> {
        let epoch = EPOCH.load(Ordering::Acquire);
        loop {
            let current = WRITER_THREADS.load(Ordering::Acquire);
            if current >= MAX_PROCESS_WRITER_THREADS {
                return None;
            }
            if WRITER_THREADS
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(Self { epoch });
            }
        }
    }
}

impl Drop for WriterPermit {
    /// 归还 writer 槽位；参数/返回值：无.
    fn drop(&mut self) {
        if self.epoch == epoch() {
            WRITER_THREADS.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// 一组文件描述符槽位.
///
/// 字段：`count` 是本 service 预留的文件数；`epoch` 是申请时的资源 epoch.
pub(crate) struct FilePermit {
    count: usize,
    epoch: u64,
}

impl FilePermit {
    /// 申请指定数量的文件槽位.
    ///
    /// 参数：`count` 是保守预留的文件描述符数，0 返回 `None`.
    /// 返回值：全部槽位一次获批时返回 permit；任一维度不足时 `None`.
    pub(crate) fn try_acquire(count: usize) -> Option<Self> {
        if count == 0 {
            return None;
        }
        let epoch = EPOCH.load(Ordering::Acquire);
        // 为后台压缩临时 fd 保留 headroom，避免总预算被服务预留完全占满后，压缩线程
        // 首次打开文件就 EMFILE.
        let limit = file_limit().saturating_sub(COMPRESSION_FILE_HEADROOM);
        loop {
            let current = LOG_FILES.load(Ordering::Acquire);
            if count > limit.saturating_sub(current) {
                return None;
            }
            if LOG_FILES
                .compare_exchange_weak(
                    current,
                    current + count,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return Some(Self { count, epoch });
            }
        }
    }
}

impl Drop for FilePermit {
    /// 归还全部文件槽位；参数/返回值：无.
    fn drop(&mut self) {
        if self.epoch == epoch() {
            LOG_FILES.fetch_sub(self.count, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 验证旧 epoch permit 不会归还到当前预算.
    ///
    /// 参数：无.
    /// 断言：构造一个过期 epoch 的 permit，drop 后计数器不变；不调用全局 reset，避免影响并行测试.
    #[test]
    fn stale_epoch_permits_are_inert() {
        let current = epoch();
        let before_writers = WRITER_THREADS.load(Ordering::Acquire);
        let before_files = LOG_FILES.load(Ordering::Acquire);
        let stale_writer = WriterPermit {
            epoch: current.wrapping_sub(1),
        };
        let stale_files = FilePermit {
            count: 2,
            epoch: current.wrapping_sub(1),
        };
        drop(stale_writer);
        drop(stale_files);
        assert_eq!(
            WRITER_THREADS.load(Ordering::Acquire),
            before_writers,
            "stale writer permit must not change the counter"
        );
        assert_eq!(
            LOG_FILES.load(Ordering::Acquire),
            before_files,
            "stale file permit must not change the counter"
        );
    }
}
