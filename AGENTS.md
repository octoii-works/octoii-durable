# AGENTS.md

- Write all repository content in English (docs, READMEs, comments, commit messages, diagnostics, and examples).
- Keep the core substrate general-purpose, minimal, and zero-magic. Do not couple core crates to any specific UI framework, ORM, JS bundler, or cloud vendor.
- Respect strict workspace layering:
  - `octara-durable-contract`: target-agnostic shared contracts (`native` + `wasm32`), no `tokio`, `hyper`, or `web-sys`.
  - `octara-durable-object`: platform-agnostic `DurableObject` primitives and native single-writer actor runtime.
  - `octara-durable-server`: explicit nested routing, parallel layout loading, streaming document shell, island protocol, and in-process test harness.
  - `octara-durable`: thin public facade re-exporting the workspace crates.
- Keep `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` passing on every change.
