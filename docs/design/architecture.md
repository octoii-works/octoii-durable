# octara-durable Architecture (v0.2)

## 1. Motivation & Positioning

Modern full-stack web frameworks (such as Next.js) couple routing, rendering, caching, bundling, and cloud deployment into a single implicit runtime. While convenient for short-lived request/response pages, that model breaks down under two structural shifts:

1. **Implicit boundary & runtime tax**: File-level directives (`'use client'`, `'use server'`), multi-layer implicit caches, heavy JS/Node toolchains, and full-page hydration add latency, fragility, and boundaries that the type system cannot enforce.
2. **Stateful, Dual-Surface (Human + Agent) applications**: Modern software is no longer just 200 ms stateless clicks from a browser. Applications increasingly serve **both humans** (streaming UI, direct manipulation, approval flows) **and automated agents/peers** (MCP, A2A, OpenAPI, CLI) over **long-lived, resumable, stateful sessions** that span minutes, hours, or days across restarts and devices.

`octara-durable` is a **general-purpose, minimal, zero-magic full-stack Rust substrate** built around four orthogonal primitives. It is intentionally UI-agnostic, runtime-agnostic at its core, and domain-agnostic: it serves SaaS apps, content sites, dashboards, real-time collaboration, APIs, and Agent-First applications equally well, and pairs naturally with `octara-host-web` / `octara-ssr` on top.

## 2. Explicit Non-Goals

- No JS/TS bundler, npm toolchain, or `node_modules` dependency.
- No built-in ORM, database lock-in, or mandatory C ABI dependencies in core crates.
- No built-in third-party SaaS or LLM/AI SDKs (Stripe, OAuth, LLM APIs, email, etc. are standard HTTP calls or pluggable effects).
- No filesystem route-scanning magic or implicit caching layers.
- No hard coupling to `octara`, any specific async runtime in core traits, or any specific cloud vendor.

## 3. Workspace Layering

```text
Application Layer:     SaaS / Content / Realtime Collaboration / Dashboards / Agent-First Apps
                                     │
Optional Extensions:   Protocol Projections (MCP / A2A / OpenAPI) · Storage / Sync Backends ·
                       Cloud Placement · Auth / Policy Guards · Edge Runtimes (CF DO)
                                     │
Optional UI Layer:     octara-ssr + octara-host-web (Islands / Full Web App) | Plain HTML
──────────────────────────────────────────────────────────────────────────────────────────
octara-durable Core:
  1. octara-durable-contract  (native + wasm32, serde-only; Dual-Surface contracts & manifest)
  2. octara-durable-object    (runtime-agnostic DurableObject + atomic turn commit + Effect outbox
                               + ObjectLocator; optional native Tokio host adapter)
  3. octara-durable-server    (Nested Router + Parallel Loaders + Streaming Document/Island +
                               HTTP/SSE/MCP gateways + in-process TestApp)
  4. octara-durable           (Facade crate)
──────────────────────────────────────────────────────────────────────────────────────────
Rust Foundation:       http / serde / bytes (+ optional tokio adapter)
```

## 4. The Four Core Primitives

### 4.1 Dual-Surface Typed Contracts (`octara-durable-contract`)

Instead of body-stripping proc-macros or maintaining separate APIs for UI and automation, every capability is declared once as an explicit Rust contract:

- **`Query`**: typed read endpoint (`GET`).
- **`Action`**: typed write/mutation endpoint (`POST`) with optional **`IdempotencyKey`** support for safe retries by unreliable networks or automated agents.
- **`EventStream`**: typed server-pushed stream (`SSE` / `WebSocket`) with monotonic **`Cursor`** support for lossless resumability (`Last-Event-ID`).
- **`IslandSpec`**: named interactive UI contract with typed `Props` serialized by the server and deserialized by the client.
- **Explicit `CachePolicy`**: every route/loader declares `NoStore`, `Public { max_age_secs, stale_while_revalidate_secs }`, or `Private { max_age_secs }`.
- **First-Class `CapabilityManifest`**: a registration-time introspection table describing all registered queries, actions, streams, durable object namespaces, and island specs, including:
  - machine-readable input/output schema descriptors,
  - explicit side-effect & safety levels (`ReadOnly`, `Idempotent`, `Mutating`, `RequiresApproval`),
  - pluggable `AuthContext` requirements.

From this single `CapabilityManifest`, thin outer layers project the **exact same capabilities** to:
- **Human surfaces**: Streaming HTML, `octara` Islands, and resumable SSE feeds.
- **Machine / Agent surfaces**: MCP tools/resources, A2A Agent Cards (`/.well-known/agent.json`), OpenAPI specs, and CLIs—without duplicating definitions or allowing drift.

### 4.2 Explicit Nested Routing & Parallel Layout Loading (`octara-durable-server`)

- Routes are assembled in explicit Rust code (`Router::new().layout(...).scope(...).page(...)`).
- When a request matches `/dashboard/projects/{id}`, the server executes all matched `Layout::load` and `Page::load` futures **in parallel**, merges `Head` metadata from outer to inner, applies explicit `CachePolicy`, and renders the resulting `Document` with optional `IslandSlot` markers.
- The server layer binds the same router and durable object namespaces to real HTTP, Resumable SSE (`Last-Event-ID`), WebSocket, and optional protocol projections (such as MCP endpoints).
- An in-process `TestApp` allows deterministic, zero-port, zero-browser testing of full HTML rendering, island prop extraction, typed actions, capability manifests, and resumable streams.

### 4.3 Runtime-Agnostic, Transactional Durable Objects (`octara-durable-object`)

- **Virtual Single-Writer Actor**: Every `(namespace, key)` pair (`ObjectId`) resolves to at most one active single-writer instance at a time, eliminating distributed locks for per-entity consistency.
- **Atomic Turn Commit**: A single turn (`on_command`, `on_alarm`, or `on_effect_finished`) commits its **KV state mutations, persisted `Event` frames (with monotonic `Cursor`s), alarm updates, and optional outbox `Effect` directives atomically** before fanning out events to live subscribers. If the process crashes mid-turn, state, event history, and alarms never diverge.
- **Optional Transactional Effect Outbox (`Effect` + `Interrupted`)**:
  - Simple objects can handle commands directly.
  - Durable workflows and Agent-First objects can declare external side effects (webhooks, payments, external API/tool invocations) transactionally in the turn commit instead of executing them inline.
  - On crash recovery or ownership handoff, in-flight effects surface an explicit **`Interrupted`** outcome rather than blindly replaying non-idempotent side effects.
- **Runtime-Agnostic Core**:
  - Core traits and state-machine abstractions avoid hard coupling to `tokio` (supporting `?Send` / single-threaded `wasm32` and deterministic simulation).
  - Native multi-core actor hosting (Tokio tasks, idle eviction, alarm timers) lives in an optional adapter/feature so the same `DurableObject` code runs on native servers, deterministic test harnesses, Cloudflare Durable Objects (`wasm32`), or external custom engines.

### 4.4 UI-Agnostic Streaming Document & Structured Island Protocol

- The server emits semantic HTML + `<head>` + explicit cache headers.
- Interactive islands are emitted as standard HTML containers:
  ```html
  <div data-octara-island="approval-card" data-octara-props='{"requestId":"req_42"}'>
    <!-- Optional SSR fallback markup to prevent CLS -->
  </div>
  ```
- Static pages ship **0 KB WASM**. Pages with islands load a lightweight native ES module (`wasm-bindgen --target web`) that mounts `octara-host-web` (or any custom mount handler) into each matching container.
- **Structured Human-in-the-Loop UI**: Because `IslandSpec` is registered in `CapabilityManifest` with typed `Props`, automated workflows and agents can surface rich, interactive views (approval cards, diff reviewers, forms, dashboards) by updating durable state or referencing an `IslandSpec`—without generating brittle raw HTML/JS.

## 5. The Four Pluggable Extension Seams

To scale cleanly from zero-dependency unit tests to single-binary self-hosting, local-first multi-device apps, edge workers, or managed cloud fleets without forking the core, `octara-durable` exposes four clean trait boundaries:

1. **Atomic Storage & State Engine Seam (`ObjectStore` / Turn Commit)**
   - Built-in `MemoryStore` for instant tests and deterministic simulation.
   - Lightweight single-binary local persistence for self-hosted deployments.
   - Clean 1:1 fit for external transactional, multi-device sync, encrypted, or edge-native storage engines.
2. **Runtime & Effect Execution Seam (Host Scheduler + `EffectRunner`)**
   - Native Tokio adapter for self-hosted binaries.
   - `wasm32` / edge runtime adapters (e.g., Cloudflare Durable Objects) and single-threaded deterministic simulation harnesses.
   - Pluggable `EffectRunner` implementations ranging from local HTTP/process runners to isolated sandboxes.
3. **Location-Transparent Placement Seam (`ObjectLocator`)**
   - Unified addressing model across local in-process actor registries, cluster forwarding, peer-to-peer relays, remote HTTP/SSE/A2A peers, and managed global placement.
4. **Auth & Capability Governance Seam (`AuthContext` + `CapabilityGuard`)**
   - Simple local auth hooks out of the box.
   - Pluggable verification and policy enforcement over `CapabilityManifest` (e.g., capability tokens, SSO/RBAC, per-action `RequiresApproval` gates, and audit trails) for both human and agent callers.

## 6. Phased Roadmap

1. **Phase 1 — Contract & Durable Seam Solidification (v0.1)**:
   - Extend `octara-durable-contract` with side-effect/approval annotations, schema descriptors, `IdempotencyKey`, and `AuthContext`.
   - Upgrade `octara-durable-object` to atomic turn commits (KV + persisted event log + alarm + optional `Effect` outbox/`Interrupted`), `ObjectLocator`, and feature-gated Tokio runtime (`wasm32`-clean core).
2. **Phase 2 — Dual-Surface Transport & Projections (v0.2)**:
   - Bind `octara-durable-server` to real HTTP + Resumable SSE (`Last-Event-ID`) + WebSocket.
   - Ship a thin MCP projection and `/.well-known/agent.json` / OpenAPI manifest projection over the exact same `Router` and `DurableObject` namespaces.
3. **Phase 3 — `octara` End-to-End Integration (v0.3)**:
   - Pair with `octara-ssr` + `octara-host-web` for a full Dual-Surface demo: a single-binary Rust app driven simultaneously by a browser UI (0 KB default WASM + selective Island) and an MCP agent over one `DurableObject`.
