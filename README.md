<h1 align="center">tracing-flare</h1>

<p align="center">Tracing-native Rust logging · bounded queue · rotation · compression · JSON Lines · health</p>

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
  <strong>English</strong> · <a href="README.zh.md">简体中文</a>
</p>

Rust logging usually formats and writes records on the calling thread, either directly
or through a blocking appender. A slow disk, a rotation, or a compression job then shows
up as latency in the code that logs. tracing-flare implements a `tracing_subscriber`
`Layer` that moves records into a bounded queue; a writer thread per service owns the
file handles and performs batching, rotation, compression, and retention in the
background.

The producer path only filters, formats, and enqueues — it never opens a file or takes a
sink lock. On one thread, the default text path sustains about 1.2–1.7M records/s, and
the batch API (`log_many`) reaches 12–17M records/s. The crate is pure Rust, with no
Python, PyO3, or `tracing-appender` dependency.

## ✨ Features

- **Tracing-native `Layer`**: compose with `EnvFilter`, `fmt`, and OpenTelemetry layers in
  the same registry. Use `install()` for a process-wide subscriber or `build()` to embed
  the layer in an existing one.
- **Producers never touch disk**: the event thread filters the level, collects spans and
  fields, formats the record, and enqueues it. Each service has its own bounded queue and
  writer thread.
- **Bounded queues**: `queue_size` limits records and `max_queued_bytes` limits estimated
  bytes. `overflow` drops new records and counts them, or blocks for at most five seconds
  on direct engine calls. `rate_limit` caps records per second.
- **Batch paths for throughput**: `log_many` accepts preformatted records and
  `log_preformatted_block` accepts up to 8 MiB of already-joined lines, bypassing tracing
  dispatch and templates.
- **Rotation and compression**: rotate at midnight, hourly, minutely, or by size. Keep a
  fixed number of archives; gzip, zstd, and lz4 compress them on background threads with
  bounded concurrency.
- **Sync and async facade**: `Logger::get_logger` returns a cached, per-name facade with
  `info` / `warn` / `error` / `critical` and async `a*` variants that emit on first poll.
- **JSON Lines**: the `json` feature turns each record into one JSON object with level,
  service, target, message, thread, and optional caller fields.
- **Observability and safety**: health snapshots with queue, drop-reason, and per-sink
  counters; path validation; Unix `0700`/`0600`; `O_NOFOLLOW` by default; control-character
  escaping; instance locking and fork handling.
- **Optional Python-style hierarchy**: `python-hierarchy` adds parent/effective levels,
  handler propagation, and per-logger handlers on top of the default name registry.

## 🚀 Quick Start

### Requirements

- Rust 1.82+ (MSRV). The repository's committed toolchain for development, tests, and
  benchmarks is Rust 1.100.
- Windows and Unix targets. The crate uses standard library I/O plus `libc` on Unix and
  `windows-sys` on Windows.
- Default features are empty. Compression codecs, JSON Lines, serde snapshots, the
  Python-style hierarchy, appender compatibility, and mimalloc are all opt-in.
- Nothing global is installed implicitly: no subscriber, allocator, or signal handler.
  `FlareConfig::install` and the `mimalloc` feature are explicit choices.

### Install

```toml
[dependencies]
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["registry", "std"] }
tracing-flare = "0.1"
```

Or with Cargo:

```bash
cargo add tracing-flare
```

For local development, a path dependency works too:

```toml
tracing-flare = { path = "../tracing-flare" }
```

### Minimal example

`Logger::init_production` is the shortest path: it installs a global subscriber with the
production template and enables dynamic services created through
`Logger::get_logger(name)`.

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

The guard must live until the process exits. Dropping it flushes and closes every writer.
The first `get_logger("billing")` call creates `logs/billing/billing.log` and its error
file; later calls with the same name return the cached facade.

```text
logs/billing/billing.log        # < ERROR
logs/billing/billing_error.log  # >= ERROR
```

With `name_as_folder(false)` and `folder("services")`, files land at
`logs/services/billing.log` instead.

### Everyday calls

Use the `flare_*` macros when the target is known at compile time, and the `Logger`
facade when the name is dynamic:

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

`flare_*` accepts the full `tracing` event syntax (`target:`, fields, format arguments).
`critical` and `flare_critical!` are Flare extensions: tracing has no CRITICAL level, so
the library emits an ERROR event with `flare_level = "CRITICAL"` and restores it in the
layer.

### Recommended setups

- **Regular services**: `Logger::init_production("logs")`, then
  `Logger::get_logger("api")`. This uses the production template with size rotation and a
  bounded dynamic-service queue.
- **High throughput**: keep the normal calls on the hot path, and use `log_many` or
  `log_preformatted_block` for batches. A simple `"%(message)s"` template also removes
  formatting cost.
- **Async services**: `Logger::get_logger(...)` plus `ainfo` / `awarn` / `aerror`. The
  event is emitted on first poll and never blocks the executor.
- **Low-latency visibility**: apply `ServiceConfig::low_latency()` — flush after each
  batch with an 8 KiB buffer.
- **Audit logs**: apply `ServiceConfig::durable()` — flush and fsync after each batch.
  Monitor `drop_reasons` because persistence increases write latency.
- **Embedding**: `FlareConfig::build()` returns `(FlareLayer, FlareGuard)` without
  touching the global subscriber.

## 📚 Guide

### Configuration

`FlareConfig` is the root builder. It owns the base path, the text template, the default
fallback service, explicit services, the unknown-target policy, and the dynamic-service
limit. `build()` validates templates, paths, and rotation settings before any writer
starts; `install()` additionally sets the global subscriber.

`ServiceConfig` is the conservative configuration; `LoggerConfig` is the production
template. Either can be passed to `FlareConfig::service`.

| Field | Default | Purpose |
|---|---|---|
| `name` | required | Service name, directory name, file stem, and default target |
| `target` | same as `name` | tracing target prefix used for routing |
| `level` | `Info` | Service threshold |
| `rotation` | `Never` | Midnight, hourly, minutely, or size rotation |
| `compression` | `None` | gzip / zstd / lz4; requires rotation |
| `files` / `console` | `true` / `false` | File sinks and stderr output |
| `name_as_folder` / `folder` | `true` / `None` | Directory layout |
| `queue_size` | `65_536` | Record budget per queue |
| `max_queued_bytes` | `queue_size × 256` | Estimated-byte budget |
| `flush_each` | `true` | Flush after each writer batch |
| `file_buffer_size` | `64 KiB` | `BufWriter` capacity |
| `sync_on_flush` / `sync_each_batch` | `false` / `false` | fsync on explicit flush / every batch |
| `overflow` | `Drop` | Drop new records, or block for at most five seconds |
| `rate_limit` | `None` | Per-second enqueue cap |
| `shards` | `1` | Parallel writers, queues, and files (maximum 16) |
| `instance_lock` | `false` | Single-instance lock file; a second Router on the same path in the same process is rejected |
| `follow_symlinks` | `false` | Allow log paths to follow symbolic links |
| `backtrace_on_error` | `false` | Capture a backtrace for ERROR and CRITICAL |

`LoggerConfig::new` provides production defaults: a 262,144-record queue, a 256 KiB file
buffer, 128 MiB × 10 size rotation, `flush_each = false`, and zstd compression when the
`compression-zstd` feature is enabled. Every field can be overridden before building:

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

`flush_each` hands data to the operating system; it is not fsync. Use
`ServiceConfig::durable()` when a crash must not lose the last batch, and
`ServiceConfig::low_latency()` when visible latency matters more than throughput.

### Routing

Every service has two names:

| Field | Role |
|---|---|
| `name` | Log directory, file name, health key, and dynamic logger name |
| `target` | tracing target prefix; also participates in `Logger::new(name)` matching |

Routing order:

1. Exact target match.
2. Prefix match on `.`, `::`, or `/` boundaries.
3. The fallback service.
4. `UnknownTarget::Drop`: drop the event and count `no_route`.
5. `UnknownTarget::Create`: allow explicit API calls to create a service; the event path
   still performs no file I/O.

A service name takes precedence over another service's target alias, and configuration
order does not change routing for already registered names.

The default layout is:

```text
logs/
  billing/
    billing.log
    billing_error.log
  inventory/
    inventory.log
    inventory_error.log
```

### Logger facade

`Logger` is a per-name entry point for both sync and async code. Events still travel
through tracing, the layer, and the writer.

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

// Async methods emit when the future is first polled.
// log.ainfo("async info").await;
```

- `get_logger` and `get_handler` use a process-wide registry, so the same name returns the
  same object. The registry caches at most 65,536 names; names longer than 1,024 bytes or
  deeper than 64 dot-separated segments are never cached, so user-supplied names cannot
  grow registry memory or parent-chain work without bound. Uncached loggers still emit
  normally, but each lookup returns a new facade.
- `Logger::new(name)` never enters the registry and never creates a service. Use it only
  when the service already exists.
- `get_logger` ignores creation errors; `try_get_logger` returns them.
- Sync methods use `#[track_caller]` to record the caller's file and line. `module_chain`
  is derived from the source path; for exact `module_path!` behavior, use the `flare_*`
  macros or native `tracing` macros.

The default text format is:

```text
[%(asctime)s-%(msecs)03d] [%(process)d:%(thread)d] [%(module_chain)s::%(lineno)d::%(levelname)s] > %(message)s
```

Supported template fields include `asctime`, `msecs`, `process`, `processName`, `thread`,
`threadName`, `module_chain`, `lineno`, `levelname`, `levelno`, `message`, `name`,
`filename`, `module`, `pathname`, `funcName`, `created`, `relativeCreated`, and
`taskName`. Unknown fields and invalid conversions fail at build time.

### Dynamic services

`UnknownTarget::Create` lets startup or low-frequency management code open services by
name; the event path never creates files automatically.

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

`guard.logger(name)` opens files and starts a writer synchronously, so call it at startup
or from a management path. The dynamic-service limit defaults to the process-wide writer
budget (256 threads) and can be lowered with `max_dynamic_services`; it cannot exceed the
hard cap of 1,024 dynamic services per router. The writer budget is shared by every router
and shard, so the effective count can be lower. Use
`guard.remove_service(name, timeout)` to close an idle dynamic service and release its
name, target, path, lock, file and writer-thread budget; the same name can be created
again after removal. A timed-out removal leaves the service in the `Closing` state:
`logger(name)` reports an explicit "being removed" error until the removal is retried and
succeeds, and `remove_service` can be retried with a new timeout.
Failed creation attempts are counted in `guard.stats().service_creation_failures`, and
`guard.health().resources` reports current writer-thread and file-descriptor budget usage
against the effective limits.

### Batching

For maximum throughput, bypass tracing dispatch and send final text records directly:

```rust
use tracing_flare::{FlareCoreLevel, FlareRecord};

let handle = guard.handle("billing").unwrap();
let core = handle.logger();
let accepted = core.log_many(
    (0..10_000).map(|index| FlareRecord::new(FlareCoreLevel::Info, format!("line {index}"))),
);
```

The facade exposes the same `log_many` and `try_log_many` methods; `try_log_many` never
honors `Overflow::Block`. Records are already final text and are not passed through the
template again. If the service uses JSON Lines, each record must be marked
`.with_json()`; unmarked records are counted under the `format` drop reason.

Already-joined line blocks use the engine logger:

```rust
let block = lines.join("\n");
let accepted = core.log_preformatted_block(FlareCoreLevel::Info, block);
```

One block is limited to 8 MiB. Control characters are still escaped line by line. JSON
Lines mode rejects this entry point.

### Async

Async methods are ordinary futures: without `await`, nothing is emitted.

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

- The caller location is captured at call time; rendering and enqueue happen on first
  poll.
- Enqueue is non-blocking on the tracing path even with `Overflow::Block`; that policy
  only affects direct engine calls.
- Lifecycle calls (`flush`, `shutdown`) remain synchronous queue barriers. Call them
  outside request hot paths.
- Calling `flush`, `close`, or `shutdown` from any callback running on a Flare writer
  thread is rejected (those calls return `false`) instead of waiting on a writer.
- A Flare writer thread must not enqueue into any Flare logger: such records are dropped
  and counted as reentrant, so sinks cannot create cross-logger wait cycles.

### Rotation and compression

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

| Mode | Archive name |
|---|---|
| Size | `billing.log.1`, `billing.log.2`, … (`.1` is newest) |
| Daily | `billing.log.2026-12-02` |
| Hourly | `billing.log.2026-12-02_15` |
| Minutely | `billing.log.2026-12-02_15-30` |

- Time rotation uses local time. On restart, the schedule is anchored to the existing
  file's modification time instead of resetting to “now”.
- Size rotation numbers from `.1`; when `keep` is reached, the oldest archive is removed.
- Compression runs on background threads after rotation. Per-sink and process-wide
  concurrency are bounded; if compression fails, the plain archive is kept and a warning
  is recorded.
- `flush` does not wait for archive compression; it only makes the current file buffer
  durable. `close` waits for in-flight compression for a bounded window (five seconds) and
  then keeps the plain archives. Size rotation skips a round when in-flight compression
  overlaps its shift steps, so the writer keeps writing to the current file.
- Selecting a codec whose feature is disabled fails during configuration validation.

### JSON Lines

Enable the `json` feature and turn on JSON Lines at the root:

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

Each record becomes one JSON object with `schema`, `time`, `level`, `service`, `target`,
`message`, `pid`, and `thread`, plus optional `fields`, `file`, `line`, `module_chain`,
and `backtrace`. Newlines in the message are escaped, so one record is always one line.

The batch API expects final text and does not serialize JSON for the caller. In JSON
Lines mode, records must be marked explicitly:

```rust
use tracing_flare::{FlareCoreLevel, FlareRecord};

let handle = guard.handle("billing").unwrap();
let core = handle.logger();
let record = FlareRecord::new(FlareCoreLevel::Info, r#"{"event":"order_created"}"#).with_json();
core.log_many([record]);
```

### Lifecycle and shutdown

```rust
use std::time::Duration;

// Wait until every service has processed the records already enqueued.
guard.flush(Some(Duration::from_secs(10)));

// Idempotent shutdown; returns the real flush/close result.
guard.shutdown(Some(Duration::from_secs(10)));

// Distinguish timeouts from sink errors.
let report = guard.shutdown_report(Some(Duration::from_secs(10)));
```

A single service can be controlled through `guard.handle(name)`, which returns a
`FlareHandle` with `flush`, `reopen`, `close`, and `snapshot`. After an external
logrotate, call `reopen`; the library never installs a signal handler.

Shutdown order is: reject new records, wait for in-flight producers, drain the queues,
flush, close, then stop the writer threads.

On Unix, a forked child must call `guard.after_fork_child()` before logging again. This
discards inherited writer buffers and sink handles (including sinks queued for removal)
and does not release the parent's instance lock. It also resets inherited process resource
budgets (writer threads, file descriptors, queue capacity, compression slots) so permits
held by the parent do not starve the child; repeated calls only clear service bindings and
do not reset the child's own budgets. The child should rebuild its configuration; a router
built in the child can register as the default for `Logger::get_logger` as usual.

### Health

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

Common snapshot fields:

| Field | Meaning |
|---|---|
| `alive` / `closed` | Writer alive / shutdown started |
| `pending` | Channel messages (a batch counts as one message) |
| `queued_records` / `queued_bytes` | Budget in use by the queue and in-flight batches |
| `peak_queued_records` / `peak_queued_bytes` | Observed budget peaks |
| `emitted` / `delivered` | Enqueued by level / written by at least one sink |
| `dropped` / `dropped_pre` / `dropped_post` | Total / rejected before enqueue / not written after |
| `drop_reasons` | `overload`, `rate_limited`, `shutdown`, `write_error`, `no_sink`, `panic`, `worker_dead`, `reentrant`, `oversize`, `format` |
| `write_errors` / `sink_panics` | Sink failure counts |
| `sinks` | Per-sink `name` / `writes` / `errors` |

Layer counters (`guard.stats()`) report `seen`, `filtered`, `no_route`, `forwarded`,
`rejected`, `layer_panics`, `reentrant`, and `format_errors`. Snapshots are read field by
field; they are not atomic point-in-time snapshots, so take them after shutdown when
strict reconciliation matters. With the `serde` feature, health and snapshot types
implement `Serialize`.

### Python-style hierarchy

The `python-hierarchy` feature adds parent/child loggers, effective levels, propagation,
and handlers. Default `get_logger` behavior is unchanged.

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

- The parent of `a.b.c` is `a.b`; the parent of `a` is root. Root has an empty name.
- An unset level inherits from the nearest ancestor; if no ancestor sets one, the service
  threshold still applies.
- Handlers propagate to ancestors and root by default. Identical handlers are
  deduplicated within one delivery.
- A logger can hold at most 16 handlers; one propagation plan collects at most 64.

### Safety

- Path components reject `..`, path separators, NUL, and control characters. On Windows,
  `:`, trailing dots or spaces, and reserved device names are also rejected.
- New Unix log directories use `0700`; logs, lock files, and compression temporaries use
  `0600`.
- Active logs use `O_NOFOLLOW` by default. Set `follow_symlinks(true)` only when a
  symlink is intentional.
- Text output escapes CR, LF, ESC, and other C0/C1 control characters to prevent log-line
  injection. One escaped record is capped at 32 MiB and truncated with a marker.
- Static and dynamic services share a path-occupancy table; two writers cannot open the
  same file.
- The library has no network client, no telemetry, and no implicit signal handler or
  allocator replacement.

### Feature flags

| Feature | Default | Effect |
|---|---|---|
| `json` | off | JSON Lines renderer |
| `compression-gzip` | off | gzip archives |
| `compression-zstd` | off | zstd archives |
| `compression-lz4` | off | lz4 archives |
| `compression` | off | All three codecs |
| `serde` | off | `Serialize` for health and snapshot types |
| `python-hierarchy` | off | Python-style logger hierarchy and handlers |
| `appender-lite` | off | `tracing-appender`-based compatibility backend |
| `mimalloc` | off | Install mimalloc as the process allocator |

`appender-lite` is a separate compatibility backend. It does not provide Flare's
rotation, compression, instance lock, or fork semantics.

### Platform notes and limitations

- `tracing` has five levels. TRACE shares the DEBUG filter slot inside the engine but
  still renders as TRACE.
- CRITICAL is an ERROR event with `flare_level = "CRITICAL"`, restored by the layer.
- `Overflow::Block` only affects direct engine calls (`FlareLogger`, including
  `log_many`); tracing events from macros and the `Logger` level methods never block.
- `module_chain` is derived from the source path and can differ from `module_path!` in
  unusual directory layouts.
- `funcName` renders as `-` because tracing metadata does not expose a reliable function
  name.
- Windows reparse-point protection currently relies on explicit configuration and path
  validation rather than a dedicated safe-open mode.

## ⚡ Performance

Numbers below are from Windows 10, 8 logical cores, a release build without mimalloc.
Each round writes 1,000,000 records and flushes once at the end. The shared development
machine varies by roughly ±20%.

| Path | Throughput |
|---|---:|
| One producer, default text template | 1.2–1.7M records/s |
| Eight producers, default text template | 3.6–4.3M records/s |
| One producer, `%(message)s` | 1.0–1.8M records/s |
| Batch `log_many`, preformatted records | 12–17M records/s |
| `log_preformatted_block`, 10k lines per block | 8.5–11.4M lines/s |
| Filtered DEBUG/TRACE on a bound service | about 25M records/s |

Per-record `Logger::info` cost is dominated by tracing dispatch, field collection,
formatting, and a single enqueue. Use the batch API when higher throughput matters:

```rust
use tracing_flare::{FlareCoreLevel, FlareRecord};

let handle = guard.handle("billing").unwrap();
let core = handle.logger();
core.log_many(
    (0..10_000).map(|index| FlareRecord::new(FlareCoreLevel::Info, format!("line {index}"))),
);
```

Each service has one writer by default. `shards(n)` adds parallel writers and files, but
ordering is only preserved within a shard and the number of archives grows per shard.

100M records/s on one producer is outside this architecture. At that rate each record has
about 10 ns, below the cost of formatting, enqueueing, and writing; multi-core aggregation
would require multiple writers, a memory sink, or higher disk bandwidth.

## 📦 Project Layout

| Path | Contents |
|---|---|
| `src/lib.rs` | Public re-exports and crate documentation |
| `src/config.rs` | `FlareConfig`, `ServiceConfig`, `LoggerConfig`, rotation/compression types |
| `src/layer.rs` | `FlareLayer`: routing, level filtering, formatting, enqueue |
| `src/router.rs` | Service registry, target routing, fallback, dynamic-service limits |
| `src/logger.rs` | `Logger` facade, name registry, sync and async entry points |
| `src/level.rs` | `FlareLevel` (five tracing levels plus CRITICAL) |
| `src/format.rs` | Text template compiler and renderer |
| `src/guard.rs` | `FlareGuard`, `FlareHandle`, health and shutdown reports |
| `src/stats.rs` | Layer counters |
| `src/lock.rs` | Single-instance lock |
| `src/hierarchy.rs` | Optional Python-style logger hierarchy |
| `src/appender.rs` | Optional `appender-lite` backend |
| `src/allocator.rs` | Optional mimalloc global allocator |
| `src/engine/` | Queue, writer, sinks, rotation, compression, records |
| `benches/flare.rs` | Criterion benchmarks |
| `tests/` | Regression, concurrency, loom, and soak tests |
| `bench/` | Baseline, gate, and performance report scripts |

## 🛠️ Development

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features -- --test-threads=1
cargo test -- --test-threads=1
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
```

Benchmarks and the regression gate:

```bash
cargo bench --features compression-gzip --bench flare -- --noplot
python bench/gate.py --threshold 0.10
python bench/perf_report.py --runs 3
```

Benchmark results depend on the machine and disk. The gate is meaningful only on the same
reference machine; refresh the baseline only after confirming the performance change is
intended.

## 🤝 Contributing

Issues and pull requests are welcome. For larger changes, open an issue first. Before
submitting, run the checks above, add a regression test for the new behavior, and update
the documentation and changelog. Performance changes should include a baseline, the
measurement environment, before/after numbers, and the gate result.

## 🙏 Acknowledgements

The API is built on the Rust [`tracing`](https://github.com/tokio-rs/tracing) and
[`tracing-subscriber`](https://github.com/tokio-rs/tracing) ecosystem. The bounded queue
uses [`crossbeam-channel`](https://github.com/crossbeam-rs/crossbeam); shared state uses
`arc-swap`; time handling uses `chrono`. Archive compression uses `flate2`, `zstd`,
`lz4_flex`, and `rayon`. Small collections use `smallvec`, errors use `thiserror`, and
platform APIs come from `libc` and `windows-sys`.

## 📈 Star History

[![Star History Chart](https://api.star-history.com/svg?repos=0xferdv/tracing-flare&type=Date)](https://star-history.com/#0xferdv/tracing-flare&Date)

## 📄 License

MIT. See [LICENSE](LICENSE).
