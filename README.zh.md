<h1 align="center">tracing-flare</h1>

<p align="center">tracing 原生日志 · 有界队列 · 轮转 · 压缩 · JSON Lines · 健康检查</p>

<p align="center">
  <a href="https://crates.io/crates/tracing-flare">
    <img src="https://img.shields.io/crates/v/tracing-flare.svg" alt="crates.io">
  </a>
  <a href="https://docs.rs/tracing-flare">
    <img src="https://img.shields.io/docsrs/tracing-flare" alt="docs.rs">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT">
  </a>
  <img src="https://img.shields.io/badge/rust-1.82%2B-orange.svg" alt="Rust 1.82+">
  <img src="https://img.shields.io/badge/platform-Windows%20%7C%20Linux%20%7C%20macOS-lightgrey.svg" alt="Platform">
</p>

<p align="center">
  <a href="README.md">English</a> · <strong>简体中文</strong>
</p>

Rust 日志通常在业务线程中完成格式化并直接写文件，或经过阻塞式 appender 写入；慢磁盘、
轮转和压缩都会变成调用方的延迟。tracing-flare 实现了一个 `tracing_subscriber`
`Layer`，把记录放入有界队列；每个 service 的 writer 线程独占文件句柄，在后台完成批量写、
轮转、压缩和保留清理。

生产路径只做过滤、格式化和入队，不打开文件，也不获取 sink 锁。单线程默认文本路径约
120–170 万条/秒，批量 API（`log_many`）约 1200–1700 万条/秒。库是纯 Rust 实现，不依赖
Python、PyO3 或 `tracing-appender`。

## ✨ 核心特性

- **tracing 原生 `Layer`**：可与 `EnvFilter`、`fmt`、OpenTelemetry 等 layer 组合进同一个
  registry。`install()` 安装进程级 subscriber，`build()` 用于嵌入已有 subscriber。
- **生产者不碰磁盘**：事件线程只做级别过滤、span 与字段收集、格式化和入队。每个 service
  有自己的有界队列和 writer 线程。
- **有界队列**：`queue_size` 限制记录数，`max_queued_bytes` 限制估算字节数。`overflow`
  可以丢弃新记录并计数，也可以在直接调用引擎时按超时阻塞（上限 5 秒）；`rate_limit`
  限制每秒入队数。
- **高吞吐批量路径**：`log_many` 接受预格式化记录，`log_preformatted_block` 接受最多
  8 MiB 的已拼接行块，绕过 tracing 分发和模板。
- **轮转与压缩**：支持按午夜、小时、分钟或大小轮转，按 `keep` 保留归档；gzip、zstd、lz4
  在后台线程压缩，并发数有上限。
- **同步与异步门面**：`Logger::get_logger` 返回按名缓存的 facade，提供
  `info` / `warn` / `error` / `critical` 以及首次 poll 时才发事件的 `a*` 方法。
- **JSON Lines**：`json` feature 把每条记录输出为一个 JSON 对象，包含级别、service、
  target、消息、线程和可选的调用点字段。
- **可观测与安全**：健康快照提供队列、丢弃原因和逐 sink 计数；路径校验；Unix
  `0700`/`0600`；默认 `O_NOFOLLOW`；控制字符转义；单实例锁和 fork 处理。
- **可选的 Python 风格层级**：`python-hierarchy` 在默认名称注册表之上提供父子关系、
  生效级别、传播和逐 logger handler。

## 🚀 快速开始

### 环境要求

- Rust 1.82+（MSRV）。仓库开发、测试和基准统一使用 Rust 1.100。
- 目标平台为 Windows 与 Unix。库使用标准库 I/O，Unix 下使用 `libc`，Windows 下使用
  `windows-sys`。
- 默认 feature 为空。压缩 codec、JSON Lines、serde 快照、Python 风格层级、appender
  兼容格式和 mimalloc 都需要显式开启。
- 库不会隐式安装任何全局状态：不设置 subscriber、不替换 allocator、不安装信号处理器。
  `FlareConfig::install` 和 `mimalloc` feature 都是显式选择。

### 安装

```toml
[dependencies]
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["registry", "std"] }
tracing-flare = "0.1"
```

或使用 Cargo：

```bash
cargo add tracing-flare
```

本地开发也可以使用 path 依赖：

```toml
tracing-flare = { path = "../tracing-flare" }
```

### 最小示例

`Logger::init_production` 是最短路径：它用生产模板安装全局 subscriber，并允许
`Logger::get_logger(name)` 按名创建动态 service。

```rust
use tracing_flare::Logger;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _guard = Logger::init_production("logs")?;

    let log = Logger::get_logger("billing");
    log.info("order created");
    log.warning("inventory is low: 3 left");

    Ok(())
}
```

guard 必须存活到进程退出。guard 被 drop 时会 flush 并关闭所有 writer。第一次
`get_logger("billing")` 会创建 `logs/billing/billing.log` 和对应的错误日志文件；
后续同名调用返回缓存的 facade。

```text
logs/billing/billing.log        # < ERROR
logs/billing/billing_error.log  # >= ERROR
```

使用 `name_as_folder(false)` 和 `folder("services")` 时，文件会放到
`logs/services/billing.log`。

### 日常调用

编译期已知 target 时使用 `flare_*` 宏；名称动态时使用 `Logger` 门面：

```rust
use tracing_flare::{flare_error, flare_info, flare_warn, Logger};

flare_info!(target: "billing", order = 42, "order created");
flare_warn!(target: "billing", "inventory low: {}", 3);
flare_error!(target: "billing", "charge failed");

let log = Logger::get_logger("billing");
log.info("order created");
log.warning("inventory is low");
log.critical("payment gateway is down");
```

`flare_*` 支持 tracing 的完整事件语法（`target:`、字段、格式化参数）。`critical` 和
`flare_critical!` 是 Flare 的扩展：tracing 没有 CRITICAL 级别，库发出 ERROR 事件并附带
`flare_level = "CRITICAL"`，由 layer 还原。

### 推荐配置

- **常规服务**：`Logger::init_production("logs")`，然后
  `Logger::get_logger("api")`。使用生产模板，包含大小轮转和有界动态 service 队列。
- **高吞吐**：热路径保持普通调用，批量写入使用 `log_many` 或
  `log_preformatted_block`。模板改成 `"%(message)s"` 也能去掉格式化成本。
- **异步服务**：`Logger::get_logger(...)` 配合 `ainfo` / `awarn` / `aerror`。事件在首次
  poll 时发出，不阻塞 executor。
- **低延迟可见性**：使用 `ServiceConfig::low_latency()`，每批 flush，8 KiB 缓冲。
- **审计日志**：使用 `ServiceConfig::durable()`，每批 flush 后 fsync。持久化会增加写延迟，
  需要同时监控 `drop_reasons`。
- **嵌入已有 subscriber**：`FlareConfig::build()` 返回 `(FlareLayer, FlareGuard)`，不会
  安装全局 subscriber。

## 📚 使用指南

### 配置

`FlareConfig` 是根构建器，持有日志根目录、文本模板、fallback service、显式 service、
未知 target 策略和动态 service 上限。`build()` 在启动 writer 之前校验模板、路径和轮转
参数；`install()` 额外安装全局 subscriber。

`ServiceConfig` 是保守配置，`LoggerConfig` 是生产模板，二者都可以传给
`FlareConfig::service`。

| 字段 | 默认值 | 说明 |
|---|---|---|
| `name` | 必填 | service 名、目录名、文件名和默认 target |
| `target` | 与 `name` 相同 | 用于路由的 tracing target 前缀 |
| `level` | `Info` | service 级别阈值 |
| `rotation` | `Never` | 午夜、小时、分钟或大小轮转 |
| `compression` | `None` | gzip / zstd / lz4；需要轮转配置 |
| `files` / `console` | `true` / `false` | 文件 sink 与 stderr 输出 |
| `name_as_folder` / `folder` | `true` / `None` | 目录布局 |
| `queue_size` | `65_536` | 每个队列的记录预算 |
| `max_queued_bytes` | `queue_size × 256` | 估算字节预算 |
| `flush_each` | `true` | 每个 writer 批次后 flush |
| `file_buffer_size` | `64 KiB` | `BufWriter` 容量 |
| `sync_on_flush` / `sync_each_batch` | `false` / `false` | 显式 flush / 每批后 fsync |
| `overflow` | `Drop` | 丢弃新记录，或按超时阻塞（最长 5 秒） |
| `rate_limit` | `None` | 每秒入队上限 |
| `shards` | `1` | writer、队列和文件的并行分片数，最大 16 |
| `instance_lock` | `false` | 单实例锁文件；同进程第二个 Router 使用同一路径会被拒绝 |
| `follow_symlinks` | `false` | 是否允许日志路径跟随符号链接 |
| `backtrace_on_error` | `false` | 为 ERROR 和 CRITICAL 捕获堆栈 |

`LoggerConfig::new` 提供生产默认值：262,144 条队列、256 KiB 文件缓冲、128 MiB × 10 份
大小轮转、`flush_each = false`；启用 `compression-zstd` 时使用 zstd。构建前可以逐项覆盖：

```rust
use tracing_flare::{FlareConfig, FlareLevel, FlareRotation, LoggerConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _guard = FlareConfig::new()
        .base_path("logs")
        .service(
            LoggerConfig::new("billing")
                .level(FlareLevel::Debug)
                .queue_size(512 * 1024)
                .rotation(FlareRotation::size(256 * 1024 * 1024, 10)),
        )
        .install()?;
    Ok(())
}
```

`flush_each` 只把数据交给操作系统，不等同于 fsync。崩溃不能丢失最后一批数据时使用
`ServiceConfig::durable()`；更看重可见延迟时使用 `ServiceConfig::low_latency()`。

### 路由

每个 service 有两个用于路由的名称：

| 字段 | 作用 |
|---|---|
| `name` | 日志目录、文件名、健康信息和动态 logger 名 |
| `target` | tracing target 前缀，也参与 `Logger::new(name)` 的名称匹配 |

路由顺序：

1. target 精确匹配。
2. 按 `.`、`::`、`/` 边界做前缀匹配。
3. fallback service。
4. `UnknownTarget::Drop`：丢弃并计入 `no_route`。
5. `UnknownTarget::Create`：只允许显式 API 创建 service，事件路径仍然不做文件 I/O。

service 名称优先于其他 service 的 target 别名，配置顺序不会改变已注册名称的路由结果。

默认目录布局：

```text
logs/
  billing/
    billing.log
    billing_error.log
  inventory/
    inventory.log
    inventory_error.log
```

### Logger 门面

`Logger` 是同步和异步共用的按名称入口，事件仍然经过 tracing、layer 和 writer：

```rust
use tracing_flare::{FlareLevel, Logger};

let log = Logger::get_logger("billing");

log.trace("trace");
log.debug("debug");
log.info("info");
log.warn("warn");
log.error("error");
log.critical("critical");
log.fatal("fatal");
log.log(FlareLevel::Info, "explicit level");

// 异步方法在 future 首次 poll 时发出事件。
// log.ainfo("async info").await;
```

- `get_logger` 和 `get_handler` 使用进程级注册表，同名返回同一对象。注册表最多缓存
  65,536 个名称；超过 1,024 字节或超过 64 段（按 `.` 分隔）的名称不进入缓存，避免用户输入
  把注册表内存和父链构建成本撑大。未缓存名称仍可正常发日志，只是每次查询都会得到新的 facade。
- `Logger::new(name)` 不进入注册表，也不会创建 service，只适合已确认 service 存在的场景。
- `get_logger` 会忽略创建错误；需要错误时使用 `try_get_logger`。
- 同步方法使用 `#[track_caller]` 记录业务调用点的文件与行号。`module_chain` 从源文件路径
  推导；需要与 `module_path!` 完全一致时，使用 `flare_*` 或原生 `tracing` 宏。

默认文本格式：

```text
[%(asctime)s-%(msecs)03d] [%(process)d:%(thread)d] [%(module_chain)s::%(lineno)d::%(levelname)s] > %(message)s
```

支持的模板字段包括 `asctime`、`msecs`、`process`、`processName`、`thread`、`threadName`、
`module_chain`、`lineno`、`levelname`、`levelno`、`message`、`name`、`filename`、`module`、
`pathname`、`funcName`、`created`、`relativeCreated` 和 `taskName`。未知字段和非法转换会在
构建阶段失败。

### 动态 service

`UnknownTarget::Create` 允许启动期或低频管理代码按名打开 service，事件路径不会自动创建
文件。

```rust
use tracing_subscriber::prelude::*;
use tracing_flare::{FlareConfig, UnknownTarget};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (layer, guard) = FlareConfig::new()
        .base_path("logs")
        .unknown_target(UnknownTarget::Create)
        .build()?;

    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        let log = guard.logger("tenant-42").unwrap();
        log.info("tenant created");
    });

    guard.flush(None);
    Ok(())
}
```

`guard.logger(name)` 会同步打开文件并启动 writer，只应在启动阶段或管理路径调用。动态
service 默认上限等于全进程 writer 线程预算（256），可通过 `max_dynamic_services` 调低，
但单个 Router 的硬上限是 1024。该预算由所有 Router 与 shard 共享，因此实际可用数量可能
更低。使用
`guard.remove_service(name, timeout)` 可关闭空闲动态 service，并释放名称、target、路径、
锁、文件描述符与 writer 线程预算；移除后同名可以再次创建。移除超时会让 service 停留在
`Closing` 状态：`logger(name)` 会返回明确的“正在移除”错误，重试 `remove_service` 成功前
不能复用该名称。创建失败次数记录在 `guard.stats().service_creation_failures`，
`guard.health().resources` 给出当前 writer 线程与文件描述符预算占用及有效上限。

### 批量写入

需要最大吞吐时，可以绕过 tracing 分发，直接提交最终文本：

```rust
use tracing_flare::{FlareCoreLevel, FlareRecord};

let handle = guard.handle("billing").unwrap();
let core = handle.logger();
let accepted = core.log_many(
    (0..10_000).map(|index| FlareRecord::new(FlareCoreLevel::Info, format!("line {index}"))),
);
```

门面也提供 `log_many` 和 `try_log_many`；`try_log_many` 不会执行 `Overflow::Block`。
记录是最终文本，不会再经过模板。JSON Lines 模式下每条记录必须标记 `.with_json()`，
未标记的记录会计入 `format` 丢弃原因。

已经拼好的行块使用引擎 logger：

```rust
let block = lines.join("\n");
let accepted = core.log_preformatted_block(FlareCoreLevel::Info, block);
```

单块上限为 8 MiB。块内每一行仍会执行控制字符转义。JSON Lines 模式拒绝该入口。

### 异步

异步方法就是普通 future：不 `await` 时不会发出任何事件。

```rust
use std::time::Duration;
use tracing_flare::Logger;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let guard = Logger::init_production("logs")?;
    let log = Logger::get_logger("api");

    log.ainfo("request accepted").await;
    log.awarn("upstream slow").await;
    log.aerror("request failed").await;

    guard.shutdown(Some(Duration::from_secs(10)));
    Ok(())
}
```

- 调用点位置在调用时捕获；格式化和入队在首次 poll 时完成。
- tracing 路径上的入队始终非阻塞，即使配置了 `Overflow::Block`；该策略只影响直接调用
  引擎的路径。
- 生命周期方法（`flush`、`shutdown`）仍是同步的队列屏障，应在请求热路径之外调用。
- 在任意 Flare writer 线程上运行的回调里调用 `flush`、`close` 或 `shutdown` 会被拒绝
  （返回 `false`），不会等待 writer。
- Flare writer 线程不能向任何 Flare logger 入队：这类记录按 reentrant 丢弃并计数，
  避免 sink 内跨 logger 写入形成等待环。

### 轮转与压缩

```rust
use tracing_flare::{FlareCompression, FlareRotation, ServiceConfig};

let daily = ServiceConfig::new("daily").rotation(FlareRotation::daily(7));
let hourly = ServiceConfig::new("hourly").rotation(FlareRotation::hourly(24));
let minutely = ServiceConfig::new("minutely").rotation(FlareRotation::minutely(60));
let sized = ServiceConfig::new("sized").rotation(FlareRotation::size(64 * 1024 * 1024, 10));
let zstd = ServiceConfig::new("zstd")
    .rotation(FlareRotation::size(128 * 1024 * 1024, 10))
    .compression(FlareCompression::Zstd);
```

| 模式 | 归档文件名 |
|---|---|
| 大小 | `billing.log.1`、`billing.log.2`……（`.1` 最新） |
| 每天 | `billing.log.2026-12-02` |
| 每小时 | `billing.log.2026-12-02_15` |
| 每分钟 | `billing.log.2026-12-02_15-30` |

- 时间轮转使用本地时间。进程重启后按已有文件的修改时间锚定轮转计划，不会重置为“从当前
  时刻开始”。
- 大小轮转从 `.1` 开始编号，达到 `keep` 后删除最旧归档。
- 压缩在轮转后由后台线程执行，单个 sink 和整个进程的并发都有上限；压缩失败时保留明文
  归档并记录告警。
- `flush` 不再等待归档压缩，只保证当前文件缓冲落盘；`close` 对在途压缩做有界等待
  （5 秒），超时后保留明文归档。大小轮转遇到在途压缩覆盖本次移位步骤时跳过本轮，
  writer 继续写当前文件。
- 选择未启用 feature 的 codec 会在配置校验阶段返回错误。

### JSON Lines

启用 `json` feature 并在根配置打开 JSON Lines：

```toml
tracing-flare = { version = "0.1", features = ["json"] }
```

```rust
use tracing_subscriber::prelude::*;
use tracing_flare::{flare_info, FlareConfig, ServiceConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (layer, guard) = FlareConfig::new()
        .base_path("logs")
        .json_lines(true)
        .service(ServiceConfig::new("billing").target("billing"))
        .build()?;

    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        flare_info!(target: "billing", "order created");
    });

    guard.flush(None);
    Ok(())
}
```

每条记录输出为一个 JSON 对象，包含 `schema`、`time`、`level`、`service`、`target`、
`message`、`pid`、`thread`，以及可选的 `fields`、`file`、`line`、`module_chain` 和
`backtrace`。消息中的换行会被转义，一条记录始终只占一行。

批量 API 接收最终文本，不会替调用方做 JSON 序列化。JSON Lines 模式下必须显式标记：

```rust
use tracing_flare::{FlareCoreLevel, FlareRecord};

let handle = guard.handle("billing").unwrap();
let core = handle.logger();
let record = FlareRecord::new(FlareCoreLevel::Info, r#"{"event":"order_created"}"#).with_json();
core.log_many([record]);
```

### 生命周期与关停

```rust
use std::time::Duration;

// 等待所有 service 处理完已入队记录。
guard.flush(Some(Duration::from_secs(10)));

// 幂等关停，返回 flush/close 的真实结果。
guard.shutdown(Some(Duration::from_secs(10)));

// 需要区分超时和 sink 错误时使用结构化报告。
let report = guard.shutdown_report(Some(Duration::from_secs(10)));
```

单个 service 可以通过 `guard.handle(name)` 获取 `FlareHandle`，执行 `flush`、`reopen`、
`close` 和 `snapshot`。外部 logrotate 后调用 `reopen`；库本身不会安装信号处理器。

关停顺序为：拒绝新记录、等待在途生产者、排空队列、flush、close、停止 writer 线程。

Unix fork 子进程在继续使用日志前必须调用 `guard.after_fork_child()`。该调用会丢弃继承
的 writer 缓冲和 sink 句柄（包括队列满时暂存的待关闭 sink），不会释放父进程的实例锁，
并重置继承的进程资源预算（writer 线程、文件描述符、队列容量、压缩槽位），避免父进程持有
的 permit 挤占子进程额度。重复调用只清空 service 绑定，不再重置子进程自己的预算。子进程
应重新构建配置；在子进程中构建的 Router 可以照常注册为 `Logger::get_logger` 的默认
router。

### 健康检查

```rust
let health = guard.health();
for service in &health.services {
    let snapshot = &service.snapshot;
    println!(
        "{} alive={} pending={} queued={} dropped={}",
        service.name, snapshot.alive, snapshot.pending, snapshot.queued_records, snapshot.dropped
    );
}

let layer = guard.stats();
println!("seen={} forwarded={}", layer.seen, layer.forwarded);
```

常用快照字段：

| 字段 | 含义 |
|---|---|
| `alive` / `closed` | writer 是否存活 / 是否已开始关停 |
| `pending` | channel 中的消息数（一个批次算一条消息） |
| `queued_records` / `queued_bytes` | 队列和在途批次占用的预算 |
| `peak_queued_records` / `peak_queued_bytes` | 观测到的预算峰值 |
| `emitted` / `delivered` | 按级别统计的入队数 / 至少写出到一个 sink 的数量 |
| `dropped` / `dropped_pre` / `dropped_post` | 总丢弃 / 入队前拒绝 / 入队后未写出 |
| `drop_reasons` | `overload`、`rate_limited`、`shutdown`、`write_error`、`no_sink`、`panic`、`worker_dead`、`reentrant`、`oversize`、`format` |
| `write_errors` / `sink_panics` | sink 失败计数 |
| `sinks` | 每个 sink 的 `name` / `writes` / `errors` |

layer 计数（`guard.stats()`）提供 `seen`、`filtered`、`no_route`、`forwarded`、
`rejected`、`layer_panics`、`reentrant` 和 `format_errors`。快照是逐字段读取的，不是
原子一致快照；需要严格对账时应在关停后再取快照。启用 `serde` feature 后，健康和快照类型
实现 `Serialize`。

### Python 风格层级

`python-hierarchy` feature 提供父子 logger、生效级别、传播和 handler。默认
`get_logger` 行为不变。

```rust
use tracing_flare::{FlareLevel, Handler, Logger};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _guard = Logger::init_production("logs")?;

    let root = Logger::root();
    root.add_handler(Handler::new("billing")?);

    let log = Logger::get_logger("billing.api");
    log.set_level(Some(FlareLevel::Debug));
    log.info("routed through the billing handler");
    Ok(())
}
```

- `a.b.c` 的父级是 `a.b`，`a` 的父级是 root；root 名字为空。
- 未设置的级别继承最近祖先；所有祖先都未设置时仍由 service 阈值决定。
- handler 默认向祖先和 root 传播；同一次投递中相同 handler 会去重。
- 单个 logger 最多挂载 16 个 handler；一次传播计划最多收集 64 个。

### 安全

- 路径组件拒绝 `..`、路径分隔符、NUL 和控制字符。Windows 额外拒绝 `:`、尾随点和空格、
  保留设备名。
- Unix 新建日志目录使用 `0700`；日志、锁文件和压缩临时文件使用 `0600`。
- 活动日志默认使用 `O_NOFOLLOW`；确实需要符号链接时才设置 `follow_symlinks(true)`。
- 文本输出会转义 CR、LF、ESC 以及其他 C0/C1 控制字符，防止日志行注入。单条转义结果
  上限为 32 MiB，超过时截断并附加标记。
- 静态和动态 service 共用路径占用表，拒绝两个 writer 写同一个文件。
- 库没有网络客户端、没有遥测，也不会隐式安装信号处理器或替换 allocator。

### feature 一览

| Feature | 默认 | 作用 |
|---|---|---|
| `json` | 关闭 | JSON Lines 渲染器 |
| `compression-gzip` | 关闭 | gzip 归档 |
| `compression-zstd` | 关闭 | zstd 归档 |
| `compression-lz4` | 关闭 | lz4 归档 |
| `compression` | 关闭 | 同时启用三种 codec |
| `serde` | 关闭 | 健康和快照类型实现 `Serialize` |
| `python-hierarchy` | 关闭 | Python 风格 logger 层级与 handler |
| `appender-lite` | 关闭 | 基于 `tracing-appender` 的兼容后端 |
| `mimalloc` | 关闭 | 安装 mimalloc 作为进程 allocator |

`appender-lite` 是独立的兼容后端，不提供 Flare 的轮转、压缩、实例锁或 fork 语义。

### 平台与限制

- tracing 只有五个级别。TRACE 在引擎内部与 DEBUG 共用过滤槽，但显示仍为 TRACE。
- CRITICAL 是 ERROR 事件加 `flare_level = "CRITICAL"`，由 layer 还原。
- `Overflow::Block` 只影响直接调用引擎的路径（`FlareLogger`，包括 `log_many`）；
  宏和 `Logger` 级别方法发出的 tracing 事件始终非阻塞。
- `module_chain` 从源文件路径推导，极端目录布局下可能与 `module_path!` 不一致。
- `funcName` 固定渲染为 `-`，因为 tracing 元数据不提供可靠的函数名。
- Windows reparse point 防护目前仍以显式配置和路径校验为主，没有独立的安全打开模式。

## ⚡ 性能

以下数据来自 Windows 10、8 逻辑核、release 构建、未启用 mimalloc。每轮写入 1,000,000 条
记录，批末执行一次 flush。共享开发机的波动约为 ±20%。

| 场景 | 吞吐 |
|---|---:|
| 单生产者，默认文本格式 | 120–170 万条/秒 |
| 8 生产者，默认文本格式 | 360–430 万条/秒 |
| 单生产者，`%(message)s` | 100–180 万条/秒 |
| 批量 `log_many`，预格式化记录 | 1200–1700 万条/秒 |
| `log_preformatted_block`，10k 行/块 | 850–1140 万行/秒 |
| 已绑定 service 的过滤后 DEBUG/TRACE | 约 2500 万条/秒 |

逐条 `Logger::info` 的成本主要在 tracing 分发、字段收集、格式化和单条入队。需要更高
吞吐时应使用批量 API：

```rust
use tracing_flare::{FlareCoreLevel, FlareRecord};

let handle = guard.handle("billing").unwrap();
let core = handle.logger();
core.log_many(
    (0..10_000).map(|index| FlareRecord::new(FlareCoreLevel::Info, format!("line {index}"))),
);
```

默认每个 service 只有一个 writer。`shards(n)` 可以并行写多个文件，但不同 shard 之间
不保证顺序，归档数量也会按 shard 成倍增加。

单生产者 100M 条/秒不在当前架构范围内。这个速率意味着每条约 10 ns 的预算，低于一次
记录格式化、入队和写盘的成本；多核聚合还需要多 writer、内存 sink 或更高的磁盘带宽。

## 📦 项目结构

| 路径 | 内容 |
|---|---|
| `src/lib.rs` | 公共 re-export 与 crate 文档 |
| `src/config.rs` | `FlareConfig`、`ServiceConfig`、`LoggerConfig` 及轮转/压缩类型 |
| `src/layer.rs` | `FlareLayer`：路由、级别过滤、格式化和入队 |
| `src/router.rs` | service 注册表、target 路由、fallback 和动态 service 上限 |
| `src/logger.rs` | `Logger` 门面、名称注册表、同步与异步入口 |
| `src/level.rs` | `FlareLevel`（tracing 五级加 CRITICAL） |
| `src/format.rs` | 文本模板编译与渲染 |
| `src/guard.rs` | `FlareGuard`、`FlareHandle`、健康与关停报告 |
| `src/stats.rs` | layer 计数器 |
| `src/lock.rs` | 单实例锁 |
| `src/hierarchy.rs` | 可选的 Python 风格 logger 层级 |
| `src/appender.rs` | 可选的 `appender-lite` 后端 |
| `src/allocator.rs` | 可选的 mimalloc 全局分配器 |
| `src/engine/` | 队列、writer、sink、轮转、压缩和记录类型 |
| `benches/flare.rs` | criterion 基准 |
| `tests/` | 回归、并发、loom 和 soak 测试 |
| `bench/` | 基线、门禁和性能报告脚本 |

## 🛠️ 开发

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features -- --test-threads=1
cargo test -- --test-threads=1
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
```

性能基准与回归门禁：

```bash
cargo bench --features compression-gzip --bench flare -- --noplot
python bench/gate.py --threshold 0.10
python bench/perf_report.py --runs 3
```

基准结果依赖机器与磁盘。门禁只应在同一台参考机上比较；刷新基线前需要确认性能变化符合
预期。

## 🤝 贡献

欢迎提交 issue 和 pull request。较大的改动请先开 issue 讨论。提交前请运行上面的检查，
为新行为补充回归测试，并同步文档与 changelog。性能改动需要提供 baseline、测量环境、
前后数据和门禁结果。

## 🙏 致谢

接口建立在 Rust [`tracing`](https://github.com/tokio-rs/tracing) 和
[`tracing-subscriber`](https://github.com/tokio-rs/tracing) 生态之上。有界队列使用
[`crossbeam-channel`](https://github.com/crossbeam-rs/crossbeam)；共享状态使用 `arc-swap`；
时间处理使用 `chrono`。归档压缩使用 `flate2`、`zstd`、`lz4_flex` 和 `rayon`。小集合
使用 `smallvec`，错误使用 `thiserror`，平台 API 来自 `libc` 和 `windows-sys`。

## 📈 Star History

[![Star History Chart](https://api.star-history.com/svg?repos=0xferdv/tracing-flare&type=Date)](https://star-history.com/#0xferdv/tracing-flare&Date)

## 📄 许可证

MIT，见 [LICENSE](LICENSE)。
