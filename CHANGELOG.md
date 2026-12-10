# Changelog

本项目遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 与语义化版本.

## [0.2.0] - 2026-12-10

> 0.1.3 已撤回（yank）：内容与 0.2.0 相同，因包含行为变更而改用 minor 版本号.

### Added

- `Overflow::Block` 的公开等待上限 `MAX_BLOCK_WAIT`（5 秒）；构建期校验超限配置.
- `ProcessResources` 与健康快照暴露进程 writer/fd 预算.
- `docs/adr/0001-concurrency-model.md`：线程、锁顺序、原子序、关停与 fork 不变量.

### Changed

- **行为变更**：`Overflow::Block(timeout)` 现在要求 `timeout <= 5s`；更大的值在
  `FlareConfig::build`/`LoggerBuilder` 阶段返回配置错误.迁移方式：把等待改到 ≤5 秒，
  或改用 `Overflow::Drop` 并依赖丢弃计数.
- `BuildError` 新增 `InvalidOverflow` 变体（该枚举未标记 `non_exhaustive`，
  穷尽匹配需要补一个分支）.
- **行为变更**：单个 Router 的 `max_dynamic_services` 硬上限为 1024；更大的值在构建期
  被拒绝.默认值仍为进程 writer 预算 256.迁移方式：拆分多个 Router/进程.
- **行为变更**：任意 Flare writer 线程上的入队现在一律按 `Reentrant` 丢弃；
  此前只拒绝同一 logger 的重入.依赖 sink 内跨 logger 直写的配置需要改为外部通道.
- **行为变更**：`flush` 不再等待归档压缩，只保证当前文件缓冲落盘；`close` 对在途压缩做
  最多 5 秒的有界等待并可能返回 `TimedOut`.迁移方式：需要“归档已压缩”时先 close.
- 大小轮转遇到在途压缩覆盖移位步骤时跳过本轮并退避，不再 `join` 压缩线程.
- `after_fork_child` 变为一次性：重复调用只清空 service 绑定，不再重置预算.
- `ServiceEntry` 的文件描述符预算改由 runtime `Arc` 持有，close 超时期间不会提前归还.
- 热路径移除每事件 `RouteTable::load_full` 与 `Arc<FlareStats>` clone；handler 计划缓存
  service 弱引用.
- Windows 锁文件使用 `FILE_FLAG_OPEN_REPARSE_POINT` 并拒绝非常规文件.

### Fixed

- writer panic 后排空队列不再泄漏队列预算.
- fork 子进程现在会丢弃 `pending_close` 中继承的 sink，避免重复写父进程缓冲.
- writer 线程内跨 logger 的 Block 写入不再可能形成等待环.
- 迟到的 `CloseSink` 不再关闭已重新加入当前表的 sink.
- 实例锁 `ACQUIRING` 占位在错误/panic 路径下通过 RAII 清理，fork 子进程也会清空.
- 时间轮转的间隔乘法改用 `checked_mul`：`interval = i64::MAX` 等配置现在返回构建错误，
  不再在 debug 构建 panic / release 构建回绕成负步长.
- 大小轮转遇到 `.u64::MAX` 归档编号时跳过顺移，不再 `+1` 溢出 panic.
- 时间/大小轮转的归档扫描改用 `DirEntry::file_type()`，不再跟随符号链接/目录联接.
- 实例锁持有者诊断改为从已打开的锁句柄读取，消除路径替换（TOCTOU）导致的链接跟随.
- layer 采集阶段新增 16 MiB 字节上限与受约束的 Debug 渲染：超大消息/字段在复制前
  就被标记并按 `Oversize` 丢弃，不再先构造一条超大 Record 再拒绝.
- Windows 压缩临时文件使用 `FILE_FLAG_OPEN_REPARSE_POINT` 并要求常规文件：预置符号链接
  不能再把截断写入引到任意目标，失败时保留明文归档.
- Windows 文件 sink 打开活动日志后校验常规文件：符号链接/目录联接不再依赖“后续写入失败”
  兜底，显式 `follow_symlinks=true` 时仍允许跟随.
- appender-lite 文件名前缀改用与 service/folder 相同的组件校验，Windows 保留设备名
  （`CON`/`COM1` 等）与尾随点/空格在构建期被拒绝.

### Internal

- 新增 `QueueLease`/`PendingBudget` 预算守卫；删除散落的手工归还点.
- `QueueBudget` 峰值计数移到独立 cache line.
- 压缩任务改为有界完成通道，writer 不再持有或 join 线程句柄.
- 日志 logger 注册表容量语义记录为最多 +63 超额（有意接受）.
- 数据接口压测用例（100M 条，默认 `#[ignore]`）：`log`/`log_many`/`log_batch`/
  `log_preformatted_block`，以及公开门面的 100M 端到端用例、1M tracing 宏用例、
  4M 并发生产 + `flush`/`reopen` 控制路径用例和 64 轮动态 service 生命周期用例；
  审计与压测记录见 `.scratch/production-audit-2/spec.md`.
- 纯逻辑测试（record/level/rotation/format 共 10 个）通过 Miri；依赖 Win32 时区 API
  或文件系统/FFI 的用例不在 Miri 下运行，原因记录在审计文档.
- 压缩归档集成测试改为在 close 后按归档出现做 30 秒有界轮询：慢 fsync 机器上
  close 的 5 秒压缩窗口可能先超时，避免环境相关的假失败.
