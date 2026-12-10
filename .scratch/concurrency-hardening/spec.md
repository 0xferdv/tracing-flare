# 并发安全收敛方案（concurrency-hardening）

## 1. 背景与目标

前两轮审计分别修复了实现级缺陷（路径身份、实例锁泄漏、生命周期状态机）与可观测性缺陷
（统计放大、轮转阻塞、fork 预算）。本方案不再逐条打补丁，而是把剩余问题归并成**一组结构性
决策**，每个决策只允许一条规则、一个实现、一组测试，完成后不再为同一失败域追加兜底。

目标：

1. 把“无限兜底”收敛为**每个失败域一条明确规则**（拒绝、丢弃、有界等待，三选一）。
2. 解决审计中仍在开放的 P1/P2：Block 关停拖尾、fork 缓冲重复写、Windows 锁文件重定向、
   每事件原子争用、压缩 join、writer panic 记账、permit 生命周期、删除锁粒度。
3. 给出可验收的完成线：P0/P1 清零、P2 全部有决定、并发门禁（loom/压力/故障注入）通过。

## 2. 设计原则（收敛规则）

- **单一规则**：同一失败域只有一个降级行为；不允许“失败后尝试第二种机制”。
- **有界一切**：等待必须有截止时间；队列、缓存、线程、fd、重试都有硬上限。
- **显式拒绝优于静默兜底**：无法保证语义时返回错误或丢弃并计数，不做“尽力而为”的第二次尝试。
- **结构正确性优于路径修补**：能用 RAII/所有权保证的不变量，不靠散落的 release/判断。
- **不新增运行时依赖**：不引入 dashmap/parking_lot/tokio；并发原语限定 std + 现有依赖。

## 3. 现状基线（已解决，不重复实现）

- 路径身份（canonical path + Unix inode）与动态/静态双 writer 防护。
- ServiceEntry 生命周期 `Active/Closing/Closed`、remove 可重试、静态 service 明确报错。
- 实例锁 owner 隔离、未发布 entry 有界关闭与释放、fork 资源 epoch。
- sink 统计身份去重、轮转阻塞对与 `rotation_degraded`、队列满时 `pending_close`。
- 生产者门 SeqCst 协议、打包队列预算、close 幂等、`finished_ok` 发布顺序。
  以上保持不变，本方案不重新设计。

## 4. 决策清单

### D1 Block 语义有界化并感知关停

**问题**：`reserve_records_blocking` / `send_timeout` 不检查 `closed`；`Duration::MAX`
回退 24 小时，close 可被生产者拖到自身超时（`src/engine/runtime/mod.rs:1872-1890`,
`:3111-3118`）。

**决策**：
1. `Overflow::Block(timeout)` 在构建期校验：`0 < timeout <= MAX_BLOCK_WAIT`（5 秒），
   超过直接 `BuildError`/`Config` 错误。公开语义写进 `FlareOverflow` 文档。
2. 阻塞预留与阻塞发送的等待循环每轮读取 `closed`，一旦关停立即返回失败（计入
   `Shutdown`），不再等满自身超时。
3. `deadline_after` 的 24 小时回退只保留给 close/flush 的用户参数溢保护，不再用于
   Block 入队。

**拒绝的替代方案**：不引入条件变量唤醒生产者（fork 继承锁风险、复杂度高）；不做“先
Block 再 Drop”的二次降级。

**测试**：Condvar 控制 sink 阻塞 + Block(5s) 生产者；close(1s) 必须在 1s 级返回，
生产者被计 `Shutdown`；Block(6s) 构建被拒绝。

### D2 fork 一次性模型

**问题**：`pending_close` 中的 sink 未执行 `discard_after_fork`，子进程 drop 时会把父进程
缓冲 flush 进真实日志（`src/engine/runtime/mod.rs:3024-3034` vs `:1737`）；
`after_fork_child` 不幂等，重复调用会破坏子进程预算记账。

**决策**：
1. `after_fork_child` 用 `FORKED_CHILD.swap(true)` 门控为**一次性**：重复调用只清
   binding，不再重置预算/epoch。
2. 定义唯一清理入口 `Shared::discard_after_fork`：遍历当前 sinks **与 pending_close**，
   逐个 `sink.discard_after_fork()`，清空暂存表。子进程不再存在任何可写的继承 sink。
3. 子进程规则写进文档：继承 runtime 一律视为死亡（closed/alive=false），任何继承 logger
   的写入计 `Shutdown`，必须重建配置后才能写日志。

**拒绝的替代方案**：不按对象逐个惰性判断 fork 状态；不在 Drop 里猜测是否 fork。

**测试**：Unix fork 测试——队列满 + 移除 sink 后 fork，子进程退出前不得向父进程文件写入
缓冲区内容；重复调用 `after_fork_child` 后新建 logger 仍能正确受预算约束。

### D3 Windows 锁文件安全

**问题**：非 Unix `open_lock_file` 跟随 reparse point，随后 `set_len(0)` 会截断重定向目标
（`src/lock.rs:334-342`、`:230-234`）。

**决策**：Windows 打开锁文件时加 `FILE_FLAG_OPEN_REPARSE_POINT`，打开后校验句柄
`metadata().is_file()`；不是常规文件直接返回 `FlareError::Lock`。Unix 保持 `O_NOFOLLOW`。
两边语义一致：**锁文件只接受常规文件，否则拒绝**。

**测试**：Windows 上尽最大能力创建 symlink/junction，断言获取锁失败且目标文件未被截断；
无权限创建链接时跳过（测试注明原因）。

### D4 每事件原子预算

**问题**：每事件 2×`RouteTable::load_full` + 1–2×weak upgrade/Arc clone +
1×`Arc<FlareStats>` clone（`src/layer.rs:204,216,267`；`src/logger.rs:701-705,1227`）。

**决策**：
1. 热路径统一用 `ArcSwap::load()` guard，不再 `load_full()`；仅跨语句持有快照时用
   `load_full`。
2. TLS 路由缓存按 `(router_id, generation)` 校验，命中直接复用缓存结果；generation 来自
   同一 guard 读到的 `RouteTable`，不新增独立原子。
3. `forward` 中 `stats` 改为借用 `&self.router.stats`，删除每事件 `Arc::clone`。
4. 明确性能基线：**每事件最多一次 service 引用计数操作**（weak upgrade）。若基准仍显示
   争用，第三批再评估“借用式路由 API”，本方案不预先实现。

**拒绝的替代方案**：不引入 TLS 强引用常驻（会延迟 service 回收，语义变化大）；不新增
全局 generation 原子（与快照可能短暂不一致）。

**测试/基准**：criterion 8 线程 emit 吞吐前后对比；要求无 >10% 回归，记录原子操作次数
（代码走查 + perf 采样）。loom 不适用于 arc-swap，改用压力测试验证缓存失效正确性。

### D5 队列预算 RAII（一次解决所有泄漏路径）

**问题**：预算预留/归还是散落的手工调用；writer panic 路径直接丢弃消息，预算永久泄漏，
快照永久虚高（`src/engine/runtime/worker.rs:539-560`）。

**决策**：
1. 引入 `QueueLease`（持有 `Arc<Shared>`、records、bytes，`Drop` 时归还预算）。
2. 预留成功后立即构造 lease；`Msg::Record/Batch/PreformattedBlock` 携带 lease，
   channel 发送失败时消息（连同 lease）返回并自动归还；writer 正常处理完批次后显式
   drop lease；writer panic 时消息/批次被丢弃，lease 同样归还。
3. 删除所有手工 `release_records` 调用点（保留一个 `Shared::release_records` 仅内部使用）。

**拒绝的替代方案**：不只在 panic 分支补一次 release（这正是“无限补丁”的模式）；
不引入单独的预算审计线程。

**测试**：发送失败、writer panic、批合并、预格式化块、close 中途各路径的预算对账；
断言静止后 `queued_records/queued_bytes == 0`。

### D6 writer 线程全局非阻塞规则

**问题**：同 logger 重入被拒，但 writer 线程向**另一个** logger 以 Block 写入可形成环
（`src/engine/runtime/mod.rs:2664`）。

**决策**：任何 Flare writer 线程上的入队调用，无论目标 logger，一律按 `Drop` 处理并计
`Reentrant`；`flush/close/reopen` 在 writer 线程上直接返回 false。sink 内禁止依赖 Flare
阻塞写入，写进 `Sink` trait 文档。

**拒绝的替代方案**：不做跨 logger 死锁检测/等待图（成本高且不可证明）；不允许“只对
Block 生效、对 Drop 放行”的分裂语义（统一规则更可验证）。

**测试**：两个 logger + Block 配置，sink 内互写必须被丢弃而不是死锁；计数为 Reentrant。

### D7 remove_service 锁边界

**问题**：`remove_dynamic` 持 name stripe 锁执行 close，慢 sink 会阻塞同 stripe 的其他
动态服务（`src/router.rs:630-674`）。

**决策**：顺序改为
1. 持 name 锁 + publish 锁：置 `Closing`；
2. **释放 name 锁**，执行 `close(timeout)`；
3. 重新取 name 锁 + publish 锁：核对 Arc 身份、摘除路由、标记 `Closed`、释放锁/fd/路径。

正确性依据：第 1 步后 name 仍在路由表中且状态为 `Closing`，`ensure` 的
`find_active_name` 会返回明确错误，不会在 close 窗口复用旧 entry；不需要用 name 锁串行化
整个 close。锁顺序保持 `name → publish → paths`。

**测试**：两个名字哈希到同一 stripe，一个 close 被 sink 阻塞 500ms，另一个 ensure 必须
在 100ms 级完成；remove 超时后重试仍成功。

### D8 压缩任务完成信号，writer 不再 join

**问题**：flush/close/大小轮转在 writer 线程 `join` 压缩线程，大归档会停写数秒
（`src/engine/sink.rs:661-669`）。

**决策**：
1. 每个 FileSink 创建有界完成通道；压缩线程完成后发送 `(source, result)`，句柄不保存。
2. writer 在批次边界非阻塞 drain 完成通道：更新 `compression_jobs`、产出 warning。
3. 需要移动归档（大小轮转）时，如果任何在途压缩覆盖本次移位目标，**本轮跳过轮转**并
   进入既有退避（继续写当前文件），不再等待。
4. close/flush 对未完成压缩做**有界等待**（共享 deadline）；超时保留明文归档并记录
   warning，不阻塞第二次。

**拒绝的替代方案**：不做线程池/rayon 调度重构；不做 writer 内同步压缩兜底。

**测试**：慢压缩（大文件/注入延迟）下 writer 持续可写；大小轮转跳过而非阻塞；close
超时返回 false 且不丢源文件；fork 后完成通道被丢弃且不阻塞。

### D9 资源 permit 生命周期统一

**问题**：`ServiceEntry::Drop` 在 close 超时后仍释放 `FilePermit`，writer 还活着时 fd
预算被提前归还（`src/router.rs:964-977`）。

**决策**：`FilePermit` 由 `Arc<FilePermitHolder>` 持有，service entry 与每个 shard 的
`Shared` 各持一份克隆；只有 writer 全部退出且 entry 释放后，最后一个克隆 drop 才归还
预算。`WriterPermit/ProcessQueuePermit` 维持 writer 生命周期语义不变。删除
`ServiceEntry::release_file_permit` 的调用点。

**测试**：close 超时 + drop entry 后，进程 fd 预算仍被占用直到 writer 退出；正常 remove
后预算立即归还。

### D10 动态规模与路由表模型冻结

**问题**：路由表每次发布全量 clone（`src/router.rs:581-601`、`:697-733`），用户可把
`max_dynamic_services` 调到任意大；handler 路径逐 handler 解析 service
（`src/hierarchy.rs:466-486`）。

**决策**：
1. `max_dynamic_services` 硬上限 1024（构建期校验，超出报错）；默认仍为 256。理由：
   immutable snapshot + 单 publish 锁的模型在 1024 规模下可接受，超过该规模应拆分 Router。
2. 路由表继续使用不可变快照 + ArcSwap，不引入持久化 map。
3. `RoutePlan` 缓存 handler 解析结果（弱引用 + 计划 generation），每事件最多一次
   generation 读取，不再逐 handler `default_router()`/`load_full`。

**拒绝的替代方案**：不为此引入 `im`/分片 map（复杂度收益比不足）；不把 handler 解析结果
做成强引用缓存（会延长 service 生命周期）。

**测试**：1025 个动态 service 配置被拒绝；8 线程 + 多 handler 事件路径基准；计划在
generation 变化后正确重建。

### D11 剩余记账边界的处置决定

- 移除后立刻重加同一 `SinkConfig`：`CloseSink` 携带 stats_id，writer 侧核对当前表不再
  引用该身份时才 close；否则跳过。
- `QueueBudget` 峰值计数移到独立 cache line（快照路径不与 CAS 同行）。
- 实例锁 `ACQUIRING` 集合增加 RAII 清理；`close_all_after_fork` 同时清空该集合。
- 注册表容量允许多分片并发下最多 +63 超额，记录并接受（不新增第二级容量机制）。

## 5. 明确不做（反无限兜底清单）

- 不为注册表增加第二级缓存或“容量满后再尝试”的逻辑；未缓存 facade 是唯一降级。
- 不为压缩增加同步压缩兜底；无槽位/线程启动失败一律保留明文归档。
- 不为轮转增加更多重试层；每 1 秒一次、阻塞对优先，规则不变。
- 不为 fork 增加按对象的惰性修复；只有 `after_fork_child` 一次清理。
- 不扩展路由 fallback 链（name → target → prefix → fallback 已是完整语义）。
- 不做队列溢写磁盘、丢弃缓冲池、后台重放等新机制。
- 不改生产者门 SeqCst 协议、打包预算、ArcSwap 不可变快照模型。

## 6. 分批实施计划

### 批次 A：正确性/活性（必须先合入）

文件：`src/engine/runtime/mod.rs`、`src/engine/runtime/worker.rs`、
`src/engine/sink.rs`、`src/lock.rs`、`src/logger.rs`、`src/router.rs`、`src/config.rs`。

内容：D1、D2、D3、D5、D6、D7、D9。
测试：Block 关停、fork pending_close、Windows 锁、RAII 预算、writer 线程互写、remove
锁边界、permit 生命周期。

### 批次 B：热路径与层级

内容：D4、D10.2、D10.3。测试/基准：criterion 前后对比、generation 失效并发压力。

### 批次 C：压缩与规模

内容：D8、D10.1、D11。测试：慢压缩、轮转跳过、上限校验、stats_id close 核对。

### 批次 D：文档与门禁

- `docs/adr/` 新增“并发模型与不变量”文档：线程、锁顺序、原子序、关停屏障证明、fork
  规则、阻塞策略、失败域规则表。
- crates：README/README.zh 同步 Block 上限、动态上限、fork 规则、writer 线程非阻塞。
- loom 模型：生产者门 close-vs-enqueue、QueueLease 释放、pending_close 记录。
- 故障注入：rename 失败、EMFILE、权限错误、sink panic、close 超时。
- CI 脚本：fmt/clippy/test/doc + 上述门禁；注明 Windows/Unix 各自用例。

## 7. 全局验收标准（定义“一次性解决”）

1. 审计清单中 P0/P1 全部关闭；P2 全部有“已修/已排期/明确接受”记录；P3 进入文档。
2. `cargo fmt --check`、`clippy -D warnings`、`cargo test --all-features`、
   `cargo test --doc`、`RUSTDOCFLAGS=-D warnings cargo doc` 全绿。
3. loom 模型通过；8 线程压力测试下 close 在 2×timeout 内完成；队列预算静止后归零。
4. fork 测试：子进程不写父缓冲、不释放父锁、重建后正常工作。
5. 性能：热路径无 >10% 回归；记录 emit 吞吐前后数据与硬件环境。
6. 文档与 API 行为一致（Block/动态上限/fork/writer 线程规则）。

达到以上标准后，本主题不再做开放式深审，只做按变更的针对性评审。

## 8. 风险与回滚

- **D5 消息结构变化**：`Msg` 增持 `Arc<Shared>`，需评估 size；若超标改为
  `Weak<Shared>`+固定共享预算区。回滚点：保持原手工释放但补 panic 路径（不推荐）。
- **D2/D3 平台差异**：Windows 无法完全验证 junction 攻击，测试按权限跳过并记录。
- **D6 语义收紧**：sink 内跨 logger 直写从“可能成功”变为“必然丢弃”，属于行为变化，
  需在 CHANGELOG 标注。
- **D10 硬上限**：依赖 >1024 动态 service 的用户会收到构建错误，需迁移到多 Router；
  CHANGELOG 给出迁移说明。
- **D8 压缩模型**：完成通道丢失（线程异常退出）时任务计数可能挂起；用 `is_finished`
  兜底一次并在 close 超时后强制清零计数（唯一允许的补偿点，写注释说明）。

## 9. 兼容性

- `Overflow::Block` 超时上限、动态 service 硬上限、writer 线程内跨 logger 写入语义
  属于公开行为变化，按 semver 记录在 CHANGELOG。
- 其余改动为内部结构，不改变正常路径 API。

## 10. 实施记录（2026-12-07）

- D1：`MAX_BLOCK_WAIT = 5s` 在 `LoggerBuilder`/`ServiceConfig` 构建期校验；预算等待与
  channel 发送统一为 1ms 轮询并每轮读取 `closed`，关停时计 `Shutdown` 后立即返回。
- D2：`after_fork_child` 用 `swap(true)` 门控；`CoreLogger::discard_after_fork` 覆盖当前
  sink 表与 `pending_close`。
- D3：非 Unix 锁文件在 Windows 使用 `FILE_FLAG_OPEN_REPARSE_POINT` 并拒绝非常规文件；
  新增 Windows 符号链接测试（无权限创建时跳过）。
- D4：热路径改用 `Router::with_table`（`ArcSwap::load()` guard）；`forward` 借用
  `&FlareStats`；handler 计划缓存 service 弱引用。基准（本机 release，criterion 基线
  2026-12-05）：default +2.7%（噪声内），message_only 吞吐 +6.3%，无 >10% 回归。
  说明：`Logger::emit` 与 layer 各需要一次 weak upgrade 才能安全读取 service 状态，
  实际下限是每事件 ≤2 次 service 引用计数操作；未引入借用式路由 API。
- D5：**实现偏差**：`Msg` 不携带 `Arc<Shared>`，改用生产者借用式 `QueueLease` +
  writer 端 `PendingBudget`。原因是每记录一次 Arc 引用计数会在多线程生产时争用同一
  缓存行，与 D4 目标冲突；借用式守卫同样保证正常、发送失败与 panic 路径单点归还，
  且 `Msg` 尺寸不增加。已删除所有散落的手工 `release_records` 调用。
- D6：writer 线程判定改为全局 `is_writer_thread()`；任意 writer 内入队计 `Reentrant`，
  flush/close/reopen/add_sink/set_sinks 返回 false。
- D7：**复核结论**：实现前检查发现 `remove_dynamic` 已在 close 前释放 name 锁，
  审计中的“持锁 close”不成立；未改代码，仅保留现有顺序与注释。
- D8：压缩改为有界完成通道；writer 不再保存/join 线程句柄。`flush` 只做非阻塞回收，
  `close` 有界等待 5 秒，大小轮转遇到在途压缩覆盖移位步骤时跳过本轮。线程 panic 也被
  `catch_unwind` 捕获并通过通道回传失败，避免任务计数悬挂。
- D9：`FilePermit` 直接以 `Arc<FilePermit>` 由 service 入口的 runtime `Shared` 持有
  （规格中的 holder 类型无额外字段，直接用 Arc 已满足语义）；删除
  `ServiceEntry::release_file_permit` 与所有调用点。
- D10：动态 service 硬上限 1024 在 `router::build` 校验；`RoutePlan` 在构建时解析
  handler service 并缓存弱引用，失效时回退到 `Handler::service()`。
- D11：`close_removed_sink` 同时核对 stats_id 与 sink Arc 身份；QueueBudget 峰值移入
  独立 cache line；`AcquiringGuard` RAII 清理占位，`close_all_after_fork` 清空
  `ACQUIRING`；注册表 +63 超额写入文档并接受。
- 文档/门禁：新增 `docs/adr/0001-concurrency-model.md`、`CHANGELOG.md`、
  `scripts/ci.sh`；README/README.zh 同步 Block/动态上限/writer/fork/压缩语义；
  loom 模型扩展到生产者门、预算归还（成功/失败）、pending_close。
