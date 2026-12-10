//! 日志文件的进程级单实例锁.
//!
//! Unix 用 `flock`，Windows 用 `LockFileEx`；进程退出时内核自动释放.
//! 同一 Router 内通过全局路径注册表实现可重入租约；不同 Router 即使同进程也拒绝共享同一路径，
//! 避免热替换期间两个 writer 同时写同一文件.
//!
//! fork 子进程只关闭继承的文件描述符、绝不 `LOCK_UN`：内核锁属于父进程的 open file description，子
//! 进程解锁会同时释放父进程的锁.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

use crate::error::FlareError;

#[cfg(windows)]
const LOCK_OFFSET: u64 = 4096;
const OWNER_READ_ATTEMPTS: usize = 5;
const OWNER_READ_DELAY: std::time::Duration = std::time::Duration::from_millis(20);

/// 一个路径的进程内锁实例.
///
/// 字段：`path` 是规范化绝对路径；`owner_id` 是允许共享租约的 Router 身份；`file` 保存内核锁句柄；
/// `forked` 表示已在子进程丢弃；`leases` 是进程内租约计数，最后一个租约释放时才真正解锁.
pub(crate) struct InstanceLock {
    path: PathBuf,
    owner_id: u64,
    file: Mutex<Option<File>>,
    forked: AtomicBool,
    leases: AtomicUsize,
}

static HELD: OnceLock<Mutex<HashMap<PathBuf, Arc<InstanceLock>>>> = OnceLock::new();

/// 返回全局路径注册表；参数无.
fn registry() -> &'static Mutex<HashMap<PathBuf, Arc<InstanceLock>>> {
    HELD.get_or_init(|| Mutex::new(HashMap::new()))
}

/// 获取 mutex，poisoning 时取回内部值.
///
/// 参数：`mutex`；返回值：guard.
/// 日志库不应因为某个线程 panic 就让后续锁永久失败.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 获取路径的实例锁，或返回被其他进程占用的错误.
///
/// 参数：`path` 是锁文件路径.
/// 返回值：共享 `InstanceLock` 或 `FlareError::Lock`.
/// 未指定 owner 的调用使用测试 owner 0；生产路径通过 [`acquire_instance_lock_owned`] 隔离不同 Router.
#[cfg(test)]
pub(crate) fn acquire_instance_lock(path: &Path) -> Result<Arc<InstanceLock>, FlareError> {
    acquire_instance_lock_owned(path, 0)
}

/// 获取带 Router owner 的实例锁.
///
/// 参数：`path` 是锁文件路径；`owner_id` 是当前 Router 的唯一身份.
/// 返回值：共享 `InstanceLock` 或 `FlareError::Lock`.
/// 同一 Router 可重入；不同 Router 即使同进程也不能共享同一路径的 writer，防止热替换期间双写.
/// 并发首次获取通过 `acquiring` 条件变量串行化，不会在持锁状态打开第二个描述符.
pub(crate) fn acquire_instance_lock_owned(
    path: &Path,
    owner_id: u64,
) -> Result<Arc<InstanceLock>, FlareError> {
    let key = normalize(path);
    loop {
        {
            let held = lock(registry());
            if let Some(existing) = held.get(&key) {
                if existing.owner_id != owner_id {
                    return Err(FlareError::Lock(format!(
                        "log path is already locked by another Router in this process: {}",
                        key.display()
                    )));
                }
                existing.leases.fetch_add(1, Ordering::AcqRel);
                return Ok(Arc::clone(existing));
            }
        }
        let (acquiring, ready) = acquiring_state();
        let mut in_progress = lock(acquiring);
        if in_progress.contains(&key) {
            // 另一个线程正在打开/锁定同一文件；等待时不持有全局注册表，也不执行 I/O.
            let _wait = ready
                .wait(in_progress)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            continue;
        }
        in_progress.insert(key.clone());
        drop(in_progress);
        // 从插入占位到发布/失败之间任何返回路径都必须清理占位；否则同一路径的后续 acquire
        // 会永久等待一个不存在的“正在获取”线程.
        let _acquiring = AcquiringGuard { key: &key };

        let instance = Arc::new(InstanceLock {
            path: key.clone(),
            owner_id,
            file: Mutex::new(None),
            forked: AtomicBool::new(false),
            leases: AtomicUsize::new(1),
        });
        let result = instance.acquire();
        if result.is_ok() {
            // 先发布再唤醒等待者：否则等待者可能醒来却看不到条目，从而为同一路径打开第二个描述符.
            let mut held = lock(registry());
            held.entry(key.clone())
                .or_insert_with(|| Arc::clone(&instance));
        }
        result?;

        let held = lock(registry());
        return Ok(Arc::clone(held.get(&key).expect("lock published")));
    }
}

/// “正在获取”集合的 RAII 清理器.
///
/// 字段：`key` 是已插入占位的规范化路径.
/// Drop 时移除占位并唤醒等待者；覆盖成功、错误和 panic 三类退出路径.
struct AcquiringGuard<'a> {
    key: &'a Path,
}

impl Drop for AcquiringGuard<'_> {
    /// 清理占位；参数/返回值：无.
    fn drop(&mut self) {
        let (acquiring, ready) = acquiring_state();
        let mut in_progress = lock(acquiring);
        in_progress.remove(self.key);
        ready.notify_all();
    }
}

/// 返回“正在获取”集合与条件变量.
///
/// 参数：无；返回值：静态 `(Mutex<HashSet<PathBuf>>, Condvar)`.
/// 用于让并发首次获取同一路径的线程等待，而不是重复 open/加锁.
fn acquiring_state() -> &'static (Mutex<HashSet<PathBuf>>, Condvar) {
    static ACQUIRING: OnceLock<(Mutex<HashSet<PathBuf>>, Condvar)> = OnceLock::new();
    ACQUIRING.get_or_init(|| (Mutex::new(HashSet::new()), Condvar::new()))
}

/// 释放一个租约.
///
/// 参数：`path` 是锁文件路径；返回值：无.
/// 只有租约计数降到 0 才从注册表移除并真正解锁；这样多个 service 共享同一日志路径时，关闭一个不会解
/// 锁另一个仍在写的文件.
pub(crate) fn release_instance_lock(path: &Path) {
    let key = normalize(path);
    let mut held = lock(registry());
    let Some(instance) = held.get(&key).cloned() else {
        return;
    };
    let leases = instance.leases.load(Ordering::Acquire);
    if leases == 0 {
        // 防御性：旧调用方重复释放时，租约计数绝不能下溢.
        return;
    }
    if instance.leases.fetch_sub(1, Ordering::AcqRel) == 1 {
        // 先释放内核锁，再从注册表移除：若先 remove，另一个线程可在旧句柄仍持有文件锁时
        // 通过注册表检查并尝试打开第二个描述符，造成短暂的“同进程两个 writer”窗口.
        // 持有注册表锁期间释放句柄，新的 acquire 会等到移除完成后再创建实例.
        instance.release();
        held.remove(&key);
    }
}

/// fork 子进程：关闭继承的描述符但不解锁.
///
/// 参数：无；返回值：无.
/// 注册表锁可能被 fork 时的其他线程持有，因此用 `try_lock`；拿不到就直接返回，进程退出会关闭 fd.
/// 绝不对继承句柄调用 `LOCK_UN`，否则会释放父进程的锁.
pub(crate) fn close_all_after_fork() {
    // 子进程继承了“正在获取”集合；父进程若在 fork 瞬间有线程处于获取流程，子进程必须先清空
    // 占位并唤醒（单线程下无等待者），否则后续 acquire 会一直等待不存在的线程.
    {
        let (acquiring, ready) = acquiring_state();
        if let Ok(mut in_progress) = acquiring.try_lock() {
            in_progress.clear();
            ready.notify_all();
        }
    }
    // fork 时全局注册表互斥锁可能被其他线程持有；不能让子进程在继承锁上永久阻塞.
    // 进程退出仍会关闭 fd.
    let Ok(mut held) = registry().try_lock() else {
        return;
    };
    let instances: Vec<Arc<InstanceLock>> = held.drain().map(|(_, value)| value).collect();
    drop(held);
    for instance in instances {
        instance.close_after_fork();
    }
}

impl InstanceLock {
    /// 返回锁文件路径；参数无，主要用于诊断.
    #[allow(dead_code)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// 判断当前是否持有文件句柄.
    ///
    /// 参数：无；返回值：句柄是否存在；锁正被其他线程持有时保守返回 true.
    #[allow(dead_code)]
    pub(crate) fn held(&self) -> bool {
        match self.file.try_lock() {
            Ok(slot) => slot.is_some(),
            Err(_) => true,
        }
    }

    /// 打开锁文件并尝试内核加锁.
    ///
    /// 参数：无；返回值：成功持有为 `Ok(())`，被其他进程占用/IO 错误为 `FlareError::Lock`.
    /// 先创建私有目录、打开 0600 锁文件，再尝试非阻塞独占锁；成功后把 PID 写入文件仅供诊断，写失败
    /// 不影响锁.
    fn acquire(&self) -> Result<(), FlareError> {
        let mut slot = lock(&self.file);
        if slot.is_some() {
            return Ok(());
        }
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                create_private_dir(parent).map_err(|error| FlareError::Lock(error.to_string()))?;
            }
        }
        let mut file = open_lock_file(&self.path)?;
        match try_lock(&file) {
            Ok(true) => {}
            Ok(false) => {
                let owner = read_owner(&file);
                return Err(FlareError::Lock(format!(
                    "log file is already locked by another process{}{}: {}",
                    if owner.is_empty() { "" } else { " (pid=" },
                    if owner.is_empty() {
                        String::new()
                    } else {
                        format!("{owner})")
                    },
                    self.path.display()
                )));
            }
            Err(error) => return Err(FlareError::Lock(error.to_string())),
        }
        // PID 文本是尽力而为；不能因此让加锁失败.
        let _ = file.set_len(0);
        let _ = file.seek(SeekFrom::Start(0));
        let _ = file.write_all(std::process::id().to_string().as_bytes());
        let _ = file.flush();
        let _ = file.sync_all();
        *slot = Some(file);
        Ok(())
    }

    /// 释放内核锁并关闭句柄.
    ///
    /// 参数：无；返回值：无.
    /// fork 子进程只关闭句柄，不 `LOCK_UN`.
    fn release(&self) {
        let mut slot = lock(&self.file);
        if let Some(file) = slot.take() {
            if !self.forked.load(Ordering::Acquire) {
                unlock(&file);
            }
        }
    }

    /// fork 子进程：标记并关闭继承句柄.
    ///
    /// 参数：无；返回值：无.
    /// 使用 `try_lock`，避免继承锁卡死；只 drop 文件，不调用 unlock.
    pub(crate) fn close_after_fork(&self) {
        self.forked.store(true, Ordering::Release);
        if let Ok(mut slot) = self.file.try_lock() {
            if let Some(file) = slot.take() {
                // 只关闭：子进程执行 LOCK_UN 会连带释放父进程的锁.
                drop(file);
            }
        }
    }
}

impl Drop for InstanceLock {
    /// 最后一个引用 drop 时释放锁（fork 子进程除外）.
    ///
    /// 参数：`self`；返回值：无.
    /// 使用 `get_mut` 避免额外加锁；forked 时只关闭句柄.
    fn drop(&mut self) {
        if let Some(file) = self.file.get_mut().ok().and_then(Option::take) {
            if !self.forked.load(Ordering::Acquire) {
                unlock(&file);
            }
        }
    }
}

/// 把路径规范化为绝对路径.
///
/// 参数：`path`；返回值：绝对路径；失败时回退原路径.
/// 同一文件的不同相对形式必须映射到同一 key，否则会打开两个描述符.
fn normalize(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// 创建私有目录.
///
/// 参数：`path` 是目录；返回值：IO 结果.
/// Unix 用 0700，其他平台用普通递归创建.
fn create_private_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)
    }
}

/// Unix 打开锁文件.
///
/// 参数：`path`；返回值：File 或锁错误.
/// 使用 0600、O_NOFOLLOW，创建后再 chmod，防止权限过宽或被预置符号链接利用.
#[cfg(unix)]
fn open_lock_file(path: &Path) -> Result<File, FlareError> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        // 锁文件名可预测；绝不跟随其他用户预置的符号链接.
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| FlareError::Lock(error.to_string()))?;
    let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
    Ok(file)
}

/// 非 Unix 打开锁文件.
///
/// 参数：`path`；返回值：File 或锁错误.
/// 读写创建、不截断；Windows 上拒绝跟随 reparse point 并校验结果是常规文件，防止预置符号链接/
/// 目录联接把锁写到其他位置.
#[cfg(not(unix))]
fn open_lock_file(path: &Path) -> Result<File, FlareError> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // 锁路径可预测；打开链接本身而不是目标.若目标是链接，随后的常规文件校验会拒绝它.
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options
        .open(path)
        .map_err(|error| FlareError::Lock(error.to_string()))?;
    #[cfg(windows)]
    {
        // `FILE_FLAG_OPEN_REPARSE_POINT` 打开的是链接对象；目录联接/符号链接的文件类型
        // 不是常规文件，必须拒绝，否则锁语义会被绕开.
        let metadata = file
            .metadata()
            .map_err(|error| FlareError::Lock(error.to_string()))?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(FlareError::Lock(format!(
                "lock path is not a regular file: {}",
                path.display()
            )));
        }
    }
    Ok(file)
}

/// 读取锁文件中记录的持有者 PID.
///
/// 参数：`file` 是已打开但加锁失败的锁句柄；返回值：纯数字 PID 文本或空串.
/// 从已打开的句柄读取而不是按路径重开：失败与读取之间路径可能被替换成符号链接，
/// 重开会让诊断读取跟随到锁文件之外的目标（TOCTOU）.
/// 最多重试 5 次，因为刚获取锁的进程可能还没写完；纯诊断用途，失败不影响锁语义.
/// 只读取前 [`OWNER_READ_LIMIT`] 字节并校验全为 ASCII 数字：锁文件可能被外部进程/攻击者
/// 改写，无界读取会放大内存，非数字内容还会把控制字符带进错误信息.
fn read_owner(file: &File) -> String {
    const OWNER_READ_LIMIT: u64 = 32;
    for attempt in 0..OWNER_READ_ATTEMPTS {
        if let Ok(mut handle) = file.try_clone() {
            if handle.seek(SeekFrom::Start(0)).is_ok() {
                let mut text = String::new();
                let mut limited = handle.take(OWNER_READ_LIMIT);
                if limited.read_to_string(&mut text).is_ok() {
                    let text = text.trim();
                    if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) {
                        return text.to_string();
                    }
                }
            }
        }
        if attempt + 1 < OWNER_READ_ATTEMPTS {
            std::thread::sleep(OWNER_READ_DELAY);
        }
    }
    String::new()
}

/// Unix 非阻塞独占锁.
///
/// 参数：`file` 是已打开锁文件；返回值：`Ok(true)` 成功，`Ok(false)` 被占用，`Err` 其他错误.
/// `flock(LOCK_EX|LOCK_NB)`；EAGAIN/EWOULDBLOCK/EACCES 视为占用.
#[cfg(unix)]
fn try_lock(file: &File) -> std::io::Result<bool> {
    use std::os::unix::io::AsRawFd;
    // SAFETY: 调用期间 `file` 拥有有效的打开描述符.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        return Ok(true);
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(code) if code == libc::EAGAIN || code == libc::EWOULDBLOCK || code == libc::EACCES => {
            Ok(false)
        }
        _ => Err(error),
    }
}

/// Unix 解锁.
///
/// 参数：`file`；返回值：无.
/// `flock(LOCK_UN)`，错误被忽略.
#[cfg(unix)]
fn unlock(file: &File) {
    use std::os::unix::io::AsRawFd;
    // SAFETY: `file` 拥有有效打开描述符；LOCK_UN 不访问内存.
    unsafe {
        libc::flock(file.as_raw_fd(), libc::LOCK_UN);
    }
}

/// Windows 非阻塞独占锁.
///
/// 参数：`file` 是锁文件；返回值：`Ok(true)` 成功，`Ok(false)` 被占用，`Err` 其他错误.
/// 使用 `LockFileEx` 在固定 offset 锁 1 字节，失败立即返回；`ERROR_LOCK_VIOLATION` 视为占用.
#[cfg(windows)]
fn try_lock(file: &File) -> std::io::Result<bool> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{GetLastError, ERROR_LOCK_VIOLATION, HANDLE};
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};

    // 直接构造 union 字段，而不是从零值读取.访问 union 字段需要 `unsafe`；初始化 union
    // 变体是安全的，并可跨 windows-sys 版本工作.
    let mut overlapped = OVERLAPPED {
        Internal: 0,
        InternalHigh: 0,
        Anonymous: OVERLAPPED_0 {
            Anonymous: OVERLAPPED_0_0 {
                Offset: LOCK_OFFSET as u32,
                OffsetHigh: 0,
            },
        },
        hEvent: std::ptr::null_mut(),
    };
    let handle = file.as_raw_handle() as HANDLE;
    // SAFETY: `handle` 是有效文件句柄；`overlapped` 是有效的零初始化 OVERLAPPED 结构，
    // 且调用是同步/非阻塞的.
    let ok = unsafe {
        LockFileEx(
            handle,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(true);
    }
    let code = unsafe { GetLastError() };
    if code == ERROR_LOCK_VIOLATION {
        Ok(false)
    } else {
        Err(std::io::Error::from_raw_os_error(code as i32))
    }
}

/// Windows 解锁.
///
/// 参数：`file` 是锁文件；返回值：无.
/// 使用与加锁相同的 offset/长度调用 `UnlockFileEx`.
#[cfg(windows)]
fn unlock(file: &File) {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
    use windows_sys::Win32::System::IO::{OVERLAPPED, OVERLAPPED_0, OVERLAPPED_0_0};

    // 保持与 `try_lock` 相同的字节范围；构造 union 变体可避免在所有支持的 windows-sys
    // 版本上访问 unsafe union 字段.
    let mut overlapped = OVERLAPPED {
        Internal: 0,
        InternalHigh: 0,
        Anonymous: OVERLAPPED_0 {
            Anonymous: OVERLAPPED_0_0 {
                Offset: LOCK_OFFSET as u32,
                OffsetHigh: 0,
            },
        },
        hEvent: std::ptr::null_mut(),
    };
    // SAFETY: `handle` 是有效文件句柄，`overlapped` 描述与 `try_lock` 相同的字节范围；
    // UnlockFileEx 不会保留该指针.
    unsafe {
        UnlockFileEx(file.as_raw_handle() as HANDLE, 0, 1, 0, &mut overlapped);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static TEST_GUARD: Mutex<()> = Mutex::new(());

    /// 创建隔离的测试锁文件路径.
    ///
    /// 参数：`tag` 是测试名；返回值：临时目录下的锁文件路径.
    /// 先清理旧目录，保证测试可重复.
    fn temp_path(tag: &str) -> PathBuf {
        let mut dir = std::env::temp_dir();
        dir.push(format!("flare-lock-{}-{tag}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.join("service.log.lock")
    }

    /// 验证同进程可重入与租约语义.
    ///
    /// 参数：无；断言：同路径返回同一 `Arc`，释放一个租约仍保持锁，全部释放后可重新获取.
    #[test]
    fn same_process_acquire_is_reentrant_and_release_reopens() {
        let _guard = TEST_GUARD.lock().unwrap();
        let path = temp_path("reentrant");
        let first = acquire_instance_lock(&path).unwrap();
        let second = acquire_instance_lock(&path).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.held());
        // 两个所有者持有两个租约；释放一个后文件必须仍保持锁定.
        release_instance_lock(&path);
        assert!(first.held());
        release_instance_lock(&path);
        assert!(!first.held());
        let third = acquire_instance_lock(&path).unwrap();
        assert!(!Arc::ptr_eq(&first, &third));
        release_instance_lock(&path);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    /// 验证不同 Router owner 不能同进程共享同一路径锁.
    ///
    /// 参数：无；断言：第二个 owner 获取失败；第一个释放后新 owner 可获取.
    #[test]
    fn different_router_owners_are_mutually_exclusive() {
        let _guard = TEST_GUARD.lock().unwrap();
        let path = temp_path("owner");
        let first = acquire_instance_lock_owned(&path, 11).unwrap();
        let error = match acquire_instance_lock_owned(&path, 22) {
            Ok(_) => panic!("different Router must not share a writer path"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("another Router"), "{error}");
        drop(first);
        release_instance_lock(&path);
        let second = acquire_instance_lock_owned(&path, 22).unwrap();
        release_instance_lock(&path);
        drop(second);
        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    /// 验证获取占位的 RAII 清理器在 drop 时移除占位.
    ///
    /// 参数：无；断言：构造前插入的路径在 guard drop 后不再存在.
    #[test]
    fn acquiring_guard_removes_placeholder_on_drop() {
        let _guard = TEST_GUARD.lock().unwrap();
        let key = temp_path("acquiring-guard");
        let (acquiring, _) = acquiring_state();
        acquiring
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key.clone());
        {
            let _acquiring = AcquiringGuard { key: &key };
        }
        assert!(
            !acquiring
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains(&key),
            "acquiring placeholder must be removed"
        );
        let _ = fs::remove_dir_all(key.parent().unwrap());
    }

    /// 验证 Windows 上符号链接锁文件被拒绝且目标未被截断.
    ///
    /// 参数：无；断言：能创建 symlink 时 acquire 返回错误，目标内容不变；无权限创建时跳过.
    #[cfg(windows)]
    #[test]
    fn lock_file_rejects_reparse_point() {
        use std::os::windows::fs::symlink_file;
        let _guard = TEST_GUARD.lock().unwrap();
        let path = temp_path("reparse");
        let parent = path.parent().unwrap().to_path_buf();
        fs::create_dir_all(&parent).unwrap();
        let target = parent.join("target.lock");
        let link = parent.join("link.lock");
        fs::write(&target, b"target-data").unwrap();
        if symlink_file(&target, &link).is_err() {
            // 普通用户/未开启开发者模式时没有创建符号链接的权限；该用例按平台能力跳过.
            let _ = fs::remove_dir_all(&parent);
            return;
        }
        let result = acquire_instance_lock(&link);
        assert!(result.is_err(), "symlink lock path must be rejected");
        assert_eq!(fs::read(&target).unwrap(), b"target-data");
        let _ = fs::remove_dir_all(&parent);
    }

    /// 验证 Unix 锁文件权限为 0600.
    ///
    /// 参数：无；断言：创建后的锁文件 mode 为 0600.
    #[test]
    fn lock_file_is_private_on_unix() {
        #[cfg(unix)]
        {
            let _guard = TEST_GUARD.lock().unwrap();
            use std::os::unix::fs::PermissionsExt;
            let path = temp_path("mode");
            let _lock = acquire_instance_lock(&path).unwrap();
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            release_instance_lock(&path);
            let _ = fs::remove_dir_all(path.parent().unwrap());
        }
    }
}

#[cfg(all(test, unix))]
mod fork_tests {
    use super::*;
    use std::sync::Mutex;

    static FORK_GUARD: Mutex<()> = Mutex::new(());

    /// 验证 fork 子进程不能重新获取父进程锁.
    ///
    /// 参数：无；断言：子进程 `close_all_after_fork` 后再次 acquire 失败，父进程锁不受影响.
    #[test]
    #[ignore = "fork tests must run in a single-threaded process (Linux CI: --test-threads=1)"]
    fn fork_child_cannot_reacquire_parent_lock() {
        let _guard = FORK_GUARD.lock().unwrap();
        let mut dir = std::env::temp_dir();
        dir.push(format!("flare-lock-fork-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("service.log.lock");
        let parent = acquire_instance_lock(&path).unwrap();

        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            // 子进程：丢弃继承句柄后，必须无法再锁定该文件.
            close_all_after_fork();
            let code = match acquire_instance_lock(&path) {
                Ok(_) => 1,
                Err(_) => 0,
            };
            unsafe { libc::_exit(code) };
        }
        let mut status = 0;
        let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
        assert_eq!(waited, pid);
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);
        assert!(parent.held(), "child must not release parent's kernel lock");
        release_instance_lock(&path);
        let _ = fs::remove_dir_all(&dir);
    }
}
