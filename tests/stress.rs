//! 公开接口压测（默认 `#[ignore]`）.
//!
//! 运行方式：
//! `cargo test --release --all-features --test stress -- --ignored --nocapture --test-threads=1`.
//!
//! 设计原理：
//! - 公开路径包含 tracing layer、路由、格式化、文件 sink，是最接近生产的端到端压测；
//! - 100M 事件会写出数 GiB 文本，只适合在磁盘空间充足时手动运行；
//! - 断言以服务快照为准：`delivered` 必须等于发送数，`dropped` 必须为 0，
//!   否则输出完整的丢弃原因，避免“压测跑完但数据被静默丢弃”.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tracing_subscriber::prelude::*;

use tracing_flare::{
    FlareConfig, FlareGuard, FlareRotation, FlareSnapshot, ServiceConfig, UnknownTarget,
};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

/// 创建隔离临时目录.
///
/// 参数：`tag` 区分测试；返回值：已创建的目录路径.
/// 用 PID + 原子序号避免并行测试冲突.
fn temp_dir(tag: &str) -> std::path::PathBuf {
    let serial = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "flare-stress-{tag}-{}-{serial}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// 读取指定 service 的运行时快照.
///
/// 参数：`guard` 生命周期守卫；`name` service 名；返回值：该 service 的 `LoggerSnapshot`.
fn service_snapshot(guard: &FlareGuard, name: &str) -> FlareSnapshot {
    guard
        .health()
        .services
        .into_iter()
        .find(|service| service.name == name)
        .unwrap_or_else(|| panic!("service {name:?} missing from health snapshot"))
        .snapshot
}

/// 统计文件中的换行数.
///
/// 参数：`path` 是活动日志文件；返回值：物理行数.
/// 流式读取，内存占用与文件大小无关；用于核对引擎 `delivered` 与实际落盘行数.
fn count_lines(path: &std::path::Path) -> u64 {
    use std::io::Read;
    let mut file = std::fs::File::open(path).unwrap();
    let mut buffer = vec![0u8; 1 << 20];
    let mut lines = 0u64;
    loop {
        let read = file.read(&mut buffer).unwrap();
        if read == 0 {
            return lines;
        }
        lines += buffer[..read].iter().filter(|byte| **byte == b'\n').count() as u64;
    }
}

/// 断言压测会计守恒，并核对落盘行数.
///
/// 参数：`guard` 守卫；`path` 活动日志文件；`attempts` 发送事件数；`label` 用例名.
/// 返回值：实际送达条数.
/// tracing 路径按设计非阻塞：writer 短时落后时允许 `overload` 丢弃，但必须满足
/// `delivered + dropped == attempts`、丢弃只来自 `overload`，且落盘行数等于 delivered.
fn assert_conserved(
    guard: &FlareGuard,
    path: &std::path::Path,
    attempts: usize,
    label: &str,
) -> u64 {
    let snapshot = service_snapshot(guard, "stress");
    let reasons = &snapshot.drop_reasons;
    let reasons_total = reasons.overload
        + reasons.rate_limited
        + reasons.shutdown
        + reasons.write_error
        + reasons.no_sink
        + reasons.panic
        + reasons.worker_dead
        + reasons.reentrant
        + reasons.oversize
        + reasons.format;
    assert_eq!(reasons_total, snapshot.dropped, "{label}: {snapshot:?}");
    assert_eq!(
        snapshot.delivered + snapshot.dropped,
        attempts as u64,
        "{label}: {snapshot:?}"
    );
    assert_eq!(
        reasons.overload, snapshot.dropped,
        "{label}: drops must only come from non-blocking overload: {snapshot:?}"
    );
    let size = std::fs::metadata(path)
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    if size <= 1 << 30 {
        let lines = count_lines(path);
        assert_eq!(
            lines, snapshot.delivered,
            "{label}: file lines != delivered ({snapshot:?})"
        );
        lines
    } else {
        // 数 GiB 全文件逐行核对在开发机上会把压测放大数分钟；`delivered` 已由每次 sink
        // 成功调用累计，这里退化为“每条记录至少 1 字节”的下界校验.
        assert!(
            size >= snapshot.delivered,
            "{label}: file only {size} bytes for {} delivered records",
            snapshot.delivered
        );
        snapshot.delivered
    }
}
/// 构建单个文件 service 的 layer 与 guard.
///
/// 参数：`dir` 输出目录；`queue_size` 队列记录预算；`fmt` 文本模板.
/// 返回值：subscriber layer 与生命周期守卫；轮转关闭，避免压测中途触发归档.
fn build_file_service(
    dir: &std::path::Path,
    queue_size: usize,
    fmt: &str,
) -> (tracing_flare::FlareLayer, FlareGuard) {
    FlareConfig::new()
        .base_path(dir)
        .format(fmt)
        .service(
            ServiceConfig::new("stress")
                .target("stress")
                .rotation(FlareRotation::Never)
                .queue_size(queue_size),
        )
        .build()
        .unwrap()
}

/// 应用侧自适应节流：每 `every` 条检查一次引擎积压，超过 `limit` 时让出 CPU.
///
/// 参数：`handle` service 句柄；`index` 当前事件下标；`every` 检查周期；`limit` 允许的积压记录数.
/// 循环最多等 5 秒，避免 writer 异常死亡时测试永久自旋；非阻塞 tracing 路径没有其他背压手段.
fn pace(handle: &tracing_flare::FlareHandle, index: usize, every: usize, limit: usize) {
    if index % every != every - 1 {
        return;
    }
    let started = Instant::now();
    while handle.snapshot().queued_records > limit {
        if started.elapsed() > Duration::from_secs(5) {
            break;
        }
        std::thread::yield_now();
    }
}

/// 端到端压测公开门面 `Logger::info`：100M 事件写入真实文件.
///
/// 参数：无；断言：`delivered == 100M`、`dropped == 0`、落盘行数等于 100M.
/// 生产循环按写入进度自适应让出 CPU：每 4096 条检查一次引擎排队记录数，
/// 队列积压超过 32K 时 `yield_now` 等待 writer 追上，模拟“生产者不超过落盘能力”的
/// 正常业务负载.不这样做的话，非阻塞 tracing 路径会在 writer 饱和时按设计丢弃事件，
/// 只能验证会计守恒，无法验证 100M 条端到端不丢.
#[test]
#[ignore = "100M end-to-end events; release mode; writes ~700 MiB"]
fn stress_public_facade_100m() {
    const RECORDS: usize = 100_000_000;
    const CHECK_EVERY: usize = 4_096;
    const BACKLOG_LIMIT: usize = 32_768;
    let dir = temp_dir("facade");
    // 100M 条使用 message-only 模板：每行 7 字节，把盘上写入压到约 700 MiB，
    // 避免压测被磁盘带宽主导；完整默认模板由 1M tracing 宏用例覆盖.
    let (layer, guard) = build_file_service(&dir, 1_048_575, "%(message)s");
    let handle = guard.service("stress").unwrap();
    let logger = guard.logger("stress").unwrap();
    let subscriber = tracing_subscriber::registry().with(layer);
    let started = Instant::now();
    tracing::subscriber::with_default(subscriber, || {
        for index in 0..RECORDS {
            logger.info("stress");
            pace(&handle, index, CHECK_EVERY, BACKLOG_LIMIT);
        }
    });
    let elapsed = started.elapsed();
    assert!(
        guard.flush(Some(Duration::from_secs(300))),
        "flush timed out"
    );
    let delivered = assert_conserved(
        &guard,
        &dir.join("stress/stress.log"),
        RECORDS,
        "public facade",
    );
    assert_eq!(delivered, RECORDS as u64, "end-to-end records were dropped");
    let size = std::fs::metadata(dir.join("stress/stress.log"))
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let per_second = RECORDS as f64 / elapsed.as_secs_f64();
    println!(
        "public facade: {RECORDS} events in {elapsed:?} ({per_second:.0}/s, delivered={delivered}, {size} bytes)"
    );
    assert!(guard.shutdown(Some(Duration::from_secs(60))));
    let _ = std::fs::remove_dir_all(&dir);
}

/// 压测带结构化字段的 `flare_info!` 宏路径：1M 事件（默认模板，零丢失）.
///
/// 参数：无；断言：1M 事件全部送达、无丢弃、落盘行数一致.
/// 字段路径覆盖 visitor 采集、字段上限与默认模板渲染；按积压自适应节流，
/// 验证 writer 能跟上时的零丢失语义；100M 只用于纯数据入口.
#[test]
#[ignore = "1M events through tracing macros; release mode"]
fn stress_tracing_macros_1m() {
    const RECORDS: usize = 1_000_000;
    let dir = temp_dir("macros");
    let (layer, guard) = build_file_service(&dir, 65_536, tracing_flare::DEFAULT_FORMAT);
    let handle = guard.service("stress").unwrap();
    let subscriber = tracing_subscriber::registry().with(layer);
    let started = Instant::now();
    tracing::subscriber::with_default(subscriber, || {
        for index in 0..RECORDS {
            tracing_flare::flare_info!(
                target: "stress",
                order = index,
                service = "checkout",
                "order created"
            );
            pace(&handle, index, 4_096, 16_384);
        }
    });
    let elapsed = started.elapsed();
    assert!(
        guard.flush(Some(Duration::from_secs(120))),
        "flush timed out"
    );
    let delivered = assert_conserved(
        &guard,
        &dir.join("stress/stress.log"),
        RECORDS,
        "tracing macros",
    );
    assert_eq!(delivered, RECORDS as u64, "macro events were dropped");
    let per_second = RECORDS as f64 / elapsed.as_secs_f64();
    println!(
        "tracing macros: {RECORDS} events in {elapsed:?} ({per_second:.0}/s, delivered={delivered})"
    );
    assert!(guard.shutdown(Some(Duration::from_secs(60))));
    let _ = std::fs::remove_dir_all(&dir);
}

/// 压测动态 service 生命周期：64 次创建 → 写入 → 移除.
///
/// 参数：无；断言：每个 service 都能成功创建、写入并可被移除，最终 shutdown 成功.
/// 覆盖动态槽位预留/发布、文件/实例锁申请、writer 启动与关闭；用于验证反复热替换不会
/// 泄漏线程、fd 或锁.
#[test]
#[ignore = "64 dynamic service lifecycle cycles; release mode"]
fn stress_dynamic_service_lifecycle_64() {
    const SERVICES: usize = 64;
    let dir = temp_dir("dynamic");
    let (layer, guard) = FlareConfig::new()
        .base_path(&dir)
        .format("%(message)s")
        .unknown_target(UnknownTarget::Create)
        .build()
        .unwrap();
    let subscriber = tracing_subscriber::registry().with(layer);
    let started = Instant::now();
    tracing::subscriber::with_default(subscriber, || {
        for index in 0..SERVICES {
            let name = format!("svc-{index}");
            let logger = guard.logger(&name).unwrap();
            logger.info("created");
            assert!(
                guard
                    .remove_service(&name, Some(Duration::from_secs(5)))
                    .unwrap(),
                "service {name} did not stop"
            );
        }
    });
    let elapsed = started.elapsed();
    println!("dynamic services: {SERVICES} create/write/remove cycles in {elapsed:?}");
    assert!(guard.shutdown(Some(Duration::from_secs(10))));
    let _ = std::fs::remove_dir_all(&dir);
}
