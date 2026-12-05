# Coding Standards

The authoritative rules for this crate are the global Rust engineering standards in
`D:\ClaudeData\.claude\AGENT.md` (this machine). This file records the subset the reviewer
must enforce and points at the rest, so `/mattpocock-skills:code-review` can load it from the
repo.

If the global file is unavailable, the rules below are binding on their own.

## Priority

1. Correctness > safety > performance > ergonomics > binary size.
2. Performance changes need a baseline and before/after measurements.
3. Resource use must be bounded: queues, batches, caches, threads, file descriptors, record
   sizes all need a limit and a backpressure policy.
4. Errors and dropped data must be explainable: keep the source chain and count every drop
   with a reason.

## Errors and panics

- Production paths must not use `unwrap` or `expect`.
- `expect` is allowed only for a violated invariant that would be a bug.
- Libraries use `thiserror` domain errors; `?` propagation keeps `#[source]` chains.
- Error messages start lowercase, carry actionable detail, and document `# Errors`.
- `let _ =` is allowed only for explicitly ignorable results, with a comment.

## Unsafe and concurrency

- Prefer safe abstractions. Every `unsafe` block needs a `// SAFETY:` justification.
- New `unsafe` needs an audit note and, where feasible, Miri or loom coverage.
- Use the weakest correct atomic ordering; document why when `SeqCst` is required.
- Never hold a lock or borrow across `.await`; no blocking I/O while holding a lock.
- Custom lock-free structures need a loom model before they may be called safe.

## API design

- Borrow rather than clone: take `&str`, `&[T]`, `&T`.
- Use `Cow` for conditional ownership, `Arc` only for cross-thread sharing.
- Public structs keep fields private and expose accessors.
- Prefer `TryFrom`/`From` over `as` casts; no silent truncation.
- State machines use enums or typestate; IDs use newtypes.
- Feature flags must be strictly additive.

## Tests

- Tests verify observable behavior through public interfaces, not implementation details.
- Expected values come from independent, known literals or the spec, never recomputed the
  same way the code computes them.
- Concurrency tests use `Barrier`/events, not sleeps.
- New behavior needs a regression test that would fail on the old code.
- Benchmarks use criterion with `black_box`.

## Docs and comments

- Every public item has a doc comment; modules use `//!`.
- Document `# Errors`, `# Panics`, and `# Safety` where they apply.
- Comments explain why, not what; no AI filler.
- Chinese comments are welcome in this repo; keep each visual line within 100 columns
  (CJK counts as 2), one sentence per line, and document every parameter and return value.

## Definition of done

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo test --doc
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
```

A change is not done until these pass, or the delivery note explains exactly which command
could not be run and why.
