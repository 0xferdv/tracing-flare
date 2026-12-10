# ADR 0001：并发模型与不变量

- 状态：已采纳
- 日期：2026-12-07
- 范围：`src/engine/runtime`、`src/logger.rs`、`src/router.rs`、`src/layer.rs`、
  `src/lock.rs`、`src/engine/sink.rs`、`src/engine/compress.rs`

## 背景

tracing-flare 的日志路径同时涉及业务线程、writer 线程、后台压缩线程、动态 service
管理线程和 fork 子进程。并发缺陷往往不是单点 bug，而是失败域缺少唯一规则：同一场景在不
同路径上一处等待、一处丢弃、一处重试. 本 ADR 固定线程、锁、原子序、关停屏障和失败域规则，
后续改动必须先证明不破坏这些不变量.

## 线程模型

| 线程 | 职责 | 禁止事项 |
|---|---|---|
| 业务/事件线程 | 过滤、格式化、入队 | 不做文件 I/O；不等待 writer；不进入 Block 超过 5 秒 |
| writer 线程 | 批量分发、flush、close、轮转 | 不再入队任何 Flare logger；不调用任何 logger 的 flush/close/reopen/add_sink |
| 压缩线程 | 压缩已发布归档 | 不写活动文件；不等待 writer；完成后只通过有界通道回传结果 |
| 管理线程 | 动态 service 构建/移除、健康查询 | 不在持有 name/publish 锁时做阻塞 I/O |
| fork 子进程 | 重建配置 | 不使用任何继承 runtime；不 flush/close 继承 sink |

`WRITER_ID` 是 writer 线程的 TLS 身份. 规则是**全局**的：任何 Flare writer 线程上的
入队都按 `Drop` 处理并计 `Reentrant`；任何 writer 线程上的 `flush/close/reopen/add_sink`
直接返回 `false`. 不尝试跨 logger 死锁检测——等待图不可证明，直接禁止更可靠.

## 队列与预算

- 每个 shard 一条有界 channel；记录预算由打包 `QueueBudget` 同时约束记录数与估算字节数.
- 生产者门用 `SeqCst`：`active_producers` 的增/减与 `closed` 的读写必须形成单一全序，
  否则 close 可能在生产者发送之后才投递 Stop.
- 入队预算归还单点化：生产者持有借用式 `QueueLease`，成功入队后 `defuse`；writer 端用
  `PendingBudget` 在批次处理完或 panic 展开时归还. 不把 `Arc<Shared>` 放进消息，
  避免每条记录一次引用计数争用.
- writer panic 后排空 channel 时必须按消息携带的 cost 归还预算，否则 Logger 句柄仍存活
  时后续入队会永久看到 Overload.

## 锁与顺序

固定获取顺序（左侧先于右侧，禁止反向）：

1. `Router.name_locks`（按名 stripe）→ `Router.publish` → 路径 owner 表.
2. `Shared.stop_lock` → `Shared.sinks_lock`.
3. `lock::registry` → `InstanceLock.file`。
4. `lock::acquiring` 与 `registry` 不同时持有；`AcquiringGuard` 只做移除与唤醒.
5. `FileSink.inner` 只由 writer 或确认 writer 已退出的线程获取；健康检查只读原子量.

`remove_dynamic` 的顺序是刻意的：持 name+publish 锁把状态置 `Closing` 后**先释放 name
锁**，再执行有界 close；`find_active_name` 会对 `Closing/Closed` 返回明确错误，因此
name 窗口不会被复用. close 成功后重新取 name+publish 锁，核对 `Arc` 身份再摘除路由.

## 原子序

| 场景 | 序 | 原因 |
|---|---|---|
| 生产者门 `active_producers`/`closed` | SeqCst | close-vs-enqueue 需要单一全序 |
| `finished_ok` → `alive` 发布 | Release，读取 Acquire | 先发布结果再发布“已退出”，避免误报成功 |
| 级别、`closed`、`stopped` | Release/Acquire | 发布配置/状态 |
| 计数器、峰值、健康 | Relaxed | 只观测，不参与同步 |
| 资源 permit 计数 | AcqRel CAS | 准入判定与扣减必须原子成对 |
| 压缩槽 epoch | AcqRel/Acquire | fork 后旧 permit 必须失效 |

## 关停屏障证明

`close_with_report`：

1. `closed = true`（SeqCst）并串行化在 `stop_lock`.
2. 等待 `active_producers == 0`. 每个生产者先自增再读 `closed`；观察到 `false` 的生产者
   在 `end_produce` 前完成发送，所以 Stop 一定排在其后.
3. `stop_requested = true`，尝试投递 Stop；队列满时不阻塞，由 writer 在排空后自行收尾.
4. writer 排空、flush、close，先 `finished_ok.store(ok, Release)` 再
   `alive.store(false, Release)`；close 在 ack 丢失时读 `finished_ok` 而不是只看 `alive`.
5. 重复 close 在 `stopped` 后返回第一次的真实结果，不把失败粉饰成成功.

## fork 规则

`guard.after_fork_child()` 是唯一入口，且只有第一次调用重置预算：

- 继承 runtime 一律视为死亡：`closed/alive = false`，任何继承 logger 的写入计 `Shutdown`.
- 当前 sink 表与 `pending_close` 都执行 `discard_after_fork`；子进程不会 flush 父进程缓冲.
- 资源/压缩/队列预算按 epoch 重置；继承 permit 的 Drop 因 epoch 不匹配而不归还.
- 实例锁只关闭继承 fd，不 `LOCK_UN`；`ACQUIRING` 占位清空，避免等待不存在的线程.
- 重复调用只清空 service 绑定，防止抹掉子进程已创建的预算.

## 失败域规则（每域一条）

| 失败域 | 规则 |
|---|---|
| 队列满 | `Drop`：丢弃并计 Overload；`Block`：等待 ≤5 秒且感知 `closed` |
| 关停中入队 | 丢弃并计 Shutdown |
| writer 死亡 | 丢弃并计 WorkerDead；close 读 `finished_ok` 如实上报 |
| writer 线程重入（任意 logger） | 丢弃并计 Reentrant |
| 记录/块过大、限流、格式不符 | 丢弃并计数，不重试 |
| sink 返回错误/panic | 隔离、计错，writer 继续 |
| 归档发布冲突 | 不覆盖、保留已完成移位、1 秒退避后重试 |
| 在途压缩覆盖移位 | 本轮跳过轮转，继续写当前文件 |
| 压缩线程失败/panic | 回传失败结果，保留源归档，计 warning |
| close 时压缩未完成 | 有界等待 5 秒；超时保留明文归档并报 TimedOut |
| 文件打开/写入失败 | 计错；懒打开在下一次写入重试 |
| 实例锁被占用 | 构建失败，不重试、不降级 |
| 动态名额耗尽 | 构建失败并计 `service_creation_failures` |
| fork 后写入 | 丢弃并计 Shutdown；必须重建配置 |

## 规模上限

- 动态 service：默认 256（进程 writer 预算），单 Router 硬上限 1024.
- writer 线程：进程 256；log fd：进程 4096 与 OS 软限制的较小值（预留 64）.
- 队列：记录数 ≤ `MAX_QUEUE_RECORDS`，字节 ≤ `MAX_QUEUE_BYTES`；单批 512 条/4 MiB.
- logger 注册表：64 分片，容量检查与插入跨分片，最多接受 +63 超额.
- TLS 路由缓存：4 槽/线程；键 ≤256 字节；字段/模块缓存有界.

## 验证

- `tests/loom_model.rs`：动态名额、生产者门、预算归还、pending_close 的模型检查.
- `cargo test --all-features`：Block 关停、fork 丢弃、跨 logger 重入、预算对账、
  CloseSink 身份核对、压缩完成通道.
- `cargo bench --bench flare`：热路径无 >10% 回归（共享开发机只作 advisory）.
- Unix fork 测试需要 `--test-threads=1`，Windows 锁文件 reparse 测试在无权限创建符号链接时跳过.

## 后果

- 行为变更（按 semver 记录在 `CHANGELOG.md`）：Block 等待上限、动态硬上限、
  writer 线程跨 logger 入队改为丢弃、`flush` 不再等待归档压缩.
- 不引入新运行时依赖；路由继续使用不可变快照 + `ArcSwap`.
- 本主题不再做开放式深审；后续只按变更做针对性评审.
