# 生产级二轮审计与压测记录（production-audit-2）

## 1. 范围与原则

第二轮审计按企业生产标准逐个检查公共接口、热路径、边界与失败模式，只修复可复现、可归因的
真实缺陷，不再为同一失败域增加兜底层。结论以“构建期拒绝 / 有界等待 / 明确丢弃并计数”三种
规则之一收敛。

审计覆盖：`config`、`router`、`logger`、`layer`、`hierarchy`、`guard`、`stats`、`format`、
`lock`、`resource`、`engine::{rotation, compress, sink, runtime::{mod, worker}}`、`record`。

## 2. 已修复缺陷

### F1 时间轮转间隔乘法溢出（配置可触发 panic）

- 位置：`src/engine/rotation.rs` `TimeVariant::step_seconds`.
- 问题：`60 * interval` 等直接乘法，`interval = i64::MAX` 时 debug 构建 panic；
  release 构建回绕成负步长，轮转计划直接失效.
- 修复：`checked_mul` 失败返回配置错误（`rotation interval ... overflows ...`），
  `TimeRotation::new` 在构建期拒绝.
- 测试：`interval_overflow_is_rejected_as_config_error`.

### F2 归档编号 `u64::MAX + 1` 溢出

- 位置：`SizeRotation::archive_steps`.
- 问题：扫描到 `app.log.18446744073709551615` 时 `number + 1` 溢出 panic.
- 修复：`checked_add(1)`，无法顺移的归档保持原位，由保留策略后续清理.
- 测试：`archive_steps_skip_u64_max_index_without_overflow`.

### F3 归档扫描跟随符号链接

- 位置：`TimeRotation::archives`、`SizeRotation::scan`.
- 问题：`path.is_file()` 跟随符号链接/目录联接；攻击者可用预置链接把轮转的
  rename/删除引到目录之外.
- 修复：改用 `DirEntry::file_type()`，只接受目录项本身为常规文件.
- 测试：`archive_scan_ignores_symlinked_archives`（无创建链接权限时跳过）.

### F4 锁持有者诊断按路径重开（TOCTOU / 链接跟随）

- 位置：`src/lock.rs` `read_owner`.
- 问题：加锁失败后按路径重新 `File::open`，路径可能在两次打开之间被替换成符号链接，
  诊断读取跟随到锁文件之外.
- 修复：从已打开（且已通过 `O_NOFOLLOW`/reparse 校验）的锁句柄 `try_clone` 读取，
  仍限制 32 字节并校验纯数字.
- 验证：现有实例锁测试全部通过；Windows reparse 拒绝测试保留.

### F5 layer 采集阶段无界复制超大消息/字段

- 位置：`src/layer.rs` `EventVisitor`.
- 问题：消息与 Debug 字段先完整格式化/复制，再由引擎 16 MiB 单条上限拒绝；一条
  `info!("{}", huge)` 会先构造同等大小的 String，形成无界峰值内存.
- 修复：
  - 采集字节上限与引擎 `MAX_RECORD_BYTES` 对齐（16 MiB）；
  - 字符串消息按剩余额度直接复制，超限立即清空并标记 `oversized`；
  - Debug 渲染走 `BoundedWriter`，越限即停并清空缓冲；
  - 字段已满时不再渲染 Debug；
  - `oversized` 事件在 layer 直接丢弃，计入 layer `rejected` 与引擎
    `DropReason::Oversize`（新增 `Logger::count_oversized`），会计口径不变.
- 测试：`oversized_message_is_rejected_during_collection`（16 MiB + 1 消息）.

### F6 Windows 压缩临时文件未拒绝 reparse point

- 位置：`src/engine/compress.rs` `create_private`.
- 问题：文档声称 `O_NOFOLLOW` 等价保护，但 Windows 分支直接 `OpenOptions`；临时文件名
  可预测（`<archive>.tmp`），预置符号链接可让截断写入落到任意目标文件.
- 修复：Windows 使用 `FILE_FLAG_OPEN_REPARSE_POINT` 打开链接本身，并要求 metadata 是
  常规文件；失败时保留明文归档.
- 测试：`compression_temporary_path_rejects_symlink`（无创建链接权限时跳过）.

### F7 文件 sink 的 Windows 打开未校验常规文件

- 位置：`src/engine/sink.rs` `FileSinkInner::open`.
- 问题：只设置 reparse flag，依赖“后续写入失败”兜底；目录联接/符号链接会产生重复
  `write_error`，且 `FileSinkOptions::follow_symlinks` 文档仍把防护写成后续加固项.
- 修复：打开后校验 `metadata` 是常规文件（拒绝链接/目录联接），文档同步为已实现.
- 测试：`symlink_log_path_is_rejected_on_windows`（显式 `follow_symlinks=true` 时仍允许）.

### F8 appender-lite 前缀未拒绝 Windows 保留设备名

- 位置：`src/appender.rs` `validate_file_prefix`.
- 问题：service/folder 已有统一组件校验（含 `CON`/`COM1`/尾随点空格），appender 自己
  实现了一套较弱规则；`CON.2026-01-01.log` 会写向设备而不是文件.
- 修复：复用 `config::validate_component`，删除重复规则，保证同一失败域只有一条校验.
- 测试：`rejects_windows_reserved_prefixes`.

## 3. 压测矩阵（Windows 10、i5-8300H、release、LTO）

运行命令：

```text
cargo test --release --all-features --lib stress_ -- --ignored --nocapture --test-threads=1
cargo test --release --all-features --test stress -- --ignored --nocapture --test-threads=1
```

| 接口 | 数据量 | 结果 | 吞吐 |
|---|---:|---|---:|
| `Logger::log` | 100,000,000 | 全部送达，0 丢弃 | 3.04M/s |
| `Logger::log_many` | 100,000,000 | 全部送达，0 丢弃 | 9.45M/s |
| `RecordBatch + Logger::log_batch` | 100,000,000 | 全部送达，0 丢弃 | 12.95M/s |
| `Logger::log_preformatted_block` | 100,000,000 行 | 全部送达，0 丢弃 | 83.8M 行/s |
| `try_log_record/try_log_many/try_log_batch/log_record` | 5,000,000 次尝试 | 送达 + `overload` 丢弃 = 尝试数，无其它原因 | 4.74M 次/s |
| 并发生产 + `flush`/`reopen`/`snapshot`/`set_level` | 4 线程 × 1,000,000 | 4M 全部送达、0 丢弃、无死锁 | 5.89M/s |
| `flare_info!`（tracing 宏 + 默认模板 + 文件） | 1,000,000 | 落盘行数 = delivered = 1M，0 丢弃 | 1.64M/s |
| 公开门面 `Logger::info` + 文件 sink（message-only） | 100,000,000 | delivered = 100M，0 丢弃，800 MB / 100M 行 | 2.00M/s |
| 动态 service 创建 → 写入 → 移除 | 64 轮 | 全部成功，无锁/线程/fd 泄漏迹象 | 87.8ms 总计 |

压测使用计数 sink（engine 用例）与真实文件 sink（公开路径）。所有断言同时核对
`delivered + dropped == attempts`、丢弃原因拆分与文件物理行数。

## 4. 公开路径饱和特性

非阻塞 tracing 路径在生产者全速突发、writer 跟不及时按设计丢弃。默认模板的 100M 突发
实测：delivered 51,485,763、`overload` 48,514,237、落盘行数与 delivered 完全一致，会计守恒。
单 writer 文件 sink 在该机器上的可持续吞吐约 1.1–1.2M 条/秒（默认模板，约 90 MB/s）；
需要零丢失的调用方应使用批量 API、降低发送速率或扩大队列预算。

公开门面 100M 端到端用例采用应用侧自适应节流（积压 >32K 时让出 CPU），message-only
模板下实测 50.1 秒、约 2.0M 条/秒，`delivered == 100M`、`dropped == 0`、
落盘 800 MB / 100M 行与 delivered 完全一致。默认模板 + 结构化字段由 1M tracing 宏
用例覆盖（1.64M 条/秒，同样零丢失）。

## 5. 未发现问题的重点检查

- `RouteTable` 快照发布/回收、动态 service 槽位预留与取消、BuildGate 关停拒绝；
- `QueueBudget` 打包与峰值计数、`QueueLease`/`PendingBudget` 单点归还、writer panic 排空；
- 压缩槽位全局上限、临时文件私有创建、Unix 硬链接发布、Windows 备份/恢复；
- 文件 sink 轮转预检、防覆盖发布、退避窗口、部分写后的尺寸重算；
- 格式化器控制字符转义、32 MiB 转义放大上限、JSON 渲染路径、控制台批量着色；
- appender-lite 非阻塞队列/guard 生命周期、macros 转发、六级级别映射与计数下标；
- 进程 writer/fd 预算、fork epoch、实例锁租约注册表；
- gzip 多 member 流式压缩的 16 MiB 窗口与全局并发上限。

## 6. Miri 覆盖

- 工具链：nightly + miri（Windows MSVC），`MIRIFLAGS=-Zmiri-disable-isolation`.
- 通过：`record` 尺寸守护、`level` 往返映射、轮转步长/单调时间/组合策略、格式化器
  宽度/精度校验与整数填充、控制字符转义共 10 个纯逻辑测试。
- 环境限制：`midnight_archive_uses_previous_local_day` 依赖 chrono `Local::now` 的
  Win32 时区 API，Miri 不支持该外部函数，会在解释阶段中止；该用例由普通测试覆盖。
- 依赖文件系统/平台 FFI 的测试（实例锁、文件 sink、压缩线程）不在 Miri 下运行。

## 7. 结论

- 修复项均有回归测试；全量 DoD（fmt/clippy/test/doc）通过；
- Windows 链接/reparse 防护已统一到锁文件、压缩临时文件、活动日志文件与 appender-lite
  前缀四个入口，不再存在“文档声明有防护、实现缺失”的差异；
- 数据接口 100M 压测零丢失且吞吐稳定；公开路径在饱和时的丢弃行为可解释、可对账；
- 剩余容量限制（单 writer 吞吐、tracing 路径非阻塞丢弃）属于已文档化的设计取舍，
  不再以额外兜底层掩盖。
