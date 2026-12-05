//! `FlareLevel` 字符串解析的公共行为测试.
//!
//! 只穿过 crate 的公共 API，不触碰内部 `core()` 映射或渲染实现.

use tracing_flare::FlareLevel;

/// 规范标签的字面量形式（大写与小写）都解析到对应级别.
///
/// 参数：无；断言：六个规范标签的大写与小写形式都映射到对应级别.
#[test]
fn parses_every_canonical_label_case_insensitively() {
    let cases = [
        ("TRACE", FlareLevel::Trace),
        ("DEBUG", FlareLevel::Debug),
        ("INFO", FlareLevel::Info),
        ("WARNING", FlareLevel::Warn),
        ("ERROR", FlareLevel::Error),
        ("CRITICAL", FlareLevel::Critical),
    ];

    for (label, expected) in cases {
        let lower = label.to_ascii_lowercase();
        assert_eq!(FlareLevel::from_label(label), Some(expected), "{label}");
        assert_eq!(FlareLevel::from_label(&lower), Some(expected), "{lower}");
    }
}

/// 每个级别的 `label()` 输出都能解析回自身.
///
/// 参数：无；断言：`from_label(level.label()) == Some(level)` 对六个级别成立.
#[test]
fn round_trips_every_level_through_label() {
    for level in [
        FlareLevel::Trace,
        FlareLevel::Debug,
        FlareLevel::Info,
        FlareLevel::Warn,
        FlareLevel::Error,
        FlareLevel::Critical,
    ] {
        assert_eq!(
            FlareLevel::from_label(level.label()),
            Some(level),
            "{}",
            level.label()
        );
    }
}

/// 常见别名映射到对应级别，同样大小写不敏感.
///
/// 参数：无；断言：`WARN` 映射到 `Warn`，`FATAL` 映射到 `Critical`.
#[test]
fn parses_common_aliases() {
    let cases = [
        ("WARN", FlareLevel::Warn),
        ("warn", FlareLevel::Warn),
        ("FATAL", FlareLevel::Critical),
        ("fatal", FlareLevel::Critical),
    ];

    for (label, expected) in cases {
        assert_eq!(FlareLevel::from_label(label), Some(expected), "{label}");
    }
}

/// 前后空白被忽略.
///
/// 参数：无；断言：带空格、制表符、换行的标签仍解析到对应级别.
#[test]
fn trims_surrounding_whitespace() {
    assert_eq!(FlareLevel::from_label(" info "), Some(FlareLevel::Info));
    assert_eq!(
        FlareLevel::from_label("\tWARNING\n"),
        Some(FlareLevel::Warn)
    );
    assert_eq!(
        FlareLevel::from_label("  FATAL  "),
        Some(FlareLevel::Critical)
    );
}

/// 未知、空、仅空白字符串返回 `None`，不 panic.
///
/// 参数：无；断言：无法识别的输入统一得到 `None`.
#[test]
fn rejects_unknown_and_blank_labels() {
    for label in ["verbose", "", "   ", "TRACE2", "WARNINGS"] {
        assert_eq!(FlareLevel::from_label(label), None, "{label:?}");
    }
}
