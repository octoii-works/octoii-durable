# octara-durable

A minimal, zero-magic, general-purpose full-stack Rust substrate with explicit nested layouts, Dual-Surface (Human + Agent) typed contracts, resumable event streams, runtime-agnostic transactional Durable Objects, and a UI-agnostic Streaming HTML + Island protocol.

Designed to stand on its own for plain HTML / API / real-time / Agent-First services, and to pair cleanly with [`octara`](https://github.com/octoii-works/octara) (`octara-host-web` / `octara-ssr`) without Node.js, npm, or JS bundlers.

## Core Design Principles

- **General-purpose microkernel**: Only the four foundational full-stack primitives live in the core. Databases, auth providers, third-party SaaS/LLM integrations, and protocol adapters stay outside the core behind clean trait seams.
- **Zero implicit magic**: Explicit route trees, explicit `CachePolicy`, and explicit compile-time contracts (`Action`, `Query`, `EventStream`, `IslandSpec`) so both humans and coding agents can reason about every boundary statically.
- **Dual-Surface by construction**: Define capabilities once in `CapabilityManifest` (with schemas, side-effect/approval levels, and optional `IdempotencyKey`) and project them cleanly to both **Human surfaces** (Streaming HTML, `octara` Islands, Resumable SSE) and **Machine/Agent surfaces** (MCP, A2A, OpenAPI, CLI).
- **Transactional, pluggable Durable Objects**: Single-writer stateful actors with atomic turn commits (KV state + persisted event stream + alarms + optional `Effect` outbox with explicit `Interrupted` recovery). Core traits stay runtime-agnostic (`wasm32` / edge / deterministic simulation friendly) with an optional native Tokio host adapter.
- **UI-agnostic & zero-WASM by default**: Server-rendered HTML and out-of-order streaming work with 0 KB WASM; interactive and human-in-the-loop regions mount via a typed Island protocol (`octara-host-web` or custom views).

## Workspace Crates

| Crate | Role | Targets |
| --- | --- | --- |
| [`octara-durable-contract`](crates/octara-durable-contract) | Shared `Action`, `Query`, `EventStream`, `IslandSpec`, `CachePolicy`, `ObjectId`, and Dual-Surface `CapabilityManifest` contracts | `native`, `wasm32` |
| [`octara-durable-object`](crates/octara-durable-object) | Runtime-agnostic `DurableObject` trait, atomic turn commit, optional `Effect` outbox, `ObjectLocator`, and native Tokio single-writer actor host | `native` (`wasm32` core planned) |
| [`octara-durable-server`](crates/octara-durable-server) | Explicit nested `Router`, parallel layout/page loading, head merging, streaming document shell, island slot serialization, and in-process `TestApp` | `native` |
| [`octara-durable`](crates/octara-durable) | Public facade re-exporting the core substrate | `native` |

## Documentation

- [Architecture Specification (v0.2)](docs/design/architecture.md)

## Development

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
