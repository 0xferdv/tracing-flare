# 01: 从字符串解析 FlareLevel

**What to build:** 为公共类型 `FlareLevel` 增加字符串解析，让调用方可以从配置值（例如
`FLARE_LEVEL=warning`）得到对应级别。解析失败返回 `None`，不 panic，不分配临时字符串。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `FlareLevel::from_label("INFO") == Some(FlareLevel::Info)`，大小写不敏感。
- [ ] 接受 `label()` 的全部输出：`TRACE`、`DEBUG`、`INFO`、`WARNING`、`ERROR`、`CRITICAL`。
- [ ] 接受常见别名：`WARN` 映射到 `Warn`，`FATAL` 映射到 `Critical`。
- [ ] 忽略前后空白：`" info "` 返回 `Some(Info)`。
- [ ] 未知字符串、空字符串、仅空白字符串返回 `None`。
- [ ] 对每个级别满足 `from_label(level.label()) == Some(level)`。
