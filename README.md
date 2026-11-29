# octara-durable

A minimal, zero-magic, general-purpose full-stack Rust substrate with explicit nested layouts, typed contracts, resumable event streams, pluggable Durable Objects, and a UI-agnostic Streaming HTML + Island protocol.

Designed to stand on its own for plain HTML / API / real-time services, and to pair cleanly with [`octara`](https://github.com/octoii-works/octara) (`octara-host-web` / `octara-ssr`) without Node.js, npm, or JS bundlers.

## Core Design Principles

- **General-purpose microkernel**: Only the four foundational full-stack primitives live in the core. Databases, auth providers, third-party SaaS integrations (Stripe, OAuth, LLM APIs over standard HTTP), and protocol adapters stay outside the core.
- **Zero implicit magic**: Explicit route trees, explicit `CachePolicy`, and explicit compile-time contracts (`Action`, `Query`, `EventStream`, `IslandSpec`) so both humans and coding agents can reason about every boundary statically.
- **Pluggable Durable Objects**: Single-writer stateful actors with persistent storage, alarms, and real-time event fan-out. Run locally or self-hosted in a single native binary today, with a clean runtime boundary for clustered placement or edge runtimes (e.g. Cloudflare Durable Objects).
- **UI-agnostic & zero-WASM by default**: Server-rendered HTML and out-of-order streaming work with 0 KB WASM; interactive regions mount via a typed Island protocol (`octara-host-web` or custom views).
- **Mesh-ready by construction**: Location-transparent `ObjectLocator` + compile-time `CapabilityManifest` allow optional upper layers (OpenAPI, A2A / Agent Mesh, MCP) without polluting the core substrate.

## Workspace Crates

| Crate | Role | Targets |
| --- | --- | --- |
| [`octara-durable-contract`](crates/octara-durable-contract) | Shared `Action`, `Query`, `EventStream`, `IslandSpec`, `CachePolicy`, `ObjectId`, and `CapabilityManifest` contracts | `native`, `wasm32` |
| [`octara-durable-object`](crates/octara-durable-object) | Platform-agnostic `DurableObject` trait, pluggable `ObjectStorage`, `ObjectLocator`, and native Tokio single-writer actor runtime | `native` |
| [`octara-durable-server`](crates/octara-durable-server) | Explicit nested `Router`, parallel layout/page loading, head merging, streaming document shell, island slot serialization, and in-process `TestApp` | `native` |
| [`octara-durable`](crates/octara-durable) | Public facade re-exporting the core substrate | `native` |

## Documentation

- [Architecture RFC (v0.1)](docs/design/architecture.md)

## Development

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
