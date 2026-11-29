# octara-durable Architecture (v0.1)

## 1. Motivation & Positioning

Modern full-stack web frameworks (such as Next.js) couple routing, rendering, caching, bundling, and cloud deployment into a single implicit runtime. While convenient for short-lived request/response pages, that model introduces:

1. **Implicit boundary failures**: File-level directives (`'use client'`, `'use server'`) and multi-layer implicit caches are not enforced by the type system.
2. **Runtime & bundler tax**: Heavy JS/Node toolchains and full-page client hydration add latency, memory overhead, and fragility.
3. **Poor fit for stateful, streaming systems**: Long-lived connections, resumable streams, collaborative rooms, and stateful workflows must be bolted on via external services.

`octara-durable` is a **general-purpose, minimal full-stack Rust substrate** built around four orthogonal primitives. It is intentionally UI-agnostic and domain-agnostic: it serves SaaS apps, content sites, dashboards, real-time collaboration, APIs, and AI applications equally well, and pairs naturally with `octara-host-web` / `octara-ssr` on top.

## 2. Explicit Non-Goals

- No JS/TS bundler, npm toolchain, or `node_modules` dependency.
- No built-in ORM or database lock-in.
- No built-in third-party SaaS SDKs (Stripe, OAuth, LLM APIs, email, etc. are standard HTTP calls).
- No filesystem route-scanning magic or implicit caching layers.
- No hard coupling to `octara` or to any specific cloud vendor.

## 3. Workspace Layering

```text
Application Layer:     SaaS / Content / Realtime Collaboration / Dashboards / AI Apps
                                     │
Optional Extensions:   Auth / SQLite WAL / OpenAPI / A2A (Agent Mesh) / MCP / CF Runtime
                                     │
Optional UI Layer:     octara-ssr + octara-host-web (Islands / Full Web App) | Plain HTML
──────────────────────────────────────────────────────────────────────────────────────────
octara-durable Core:
  1. octara-durable-contract  (native + wasm32, serde-only)
  2. octara-durable-object    (DurableObject trait + ObjectStorage + ObjectLocator + Native Runtime)
  3. octara-durable-server    (Nested Router + Parallel Loaders + Document/Island + TestApp)
  4. octara-durable           (Facade crate)
──────────────────────────────────────────────────────────────────────────────────────────
Rust Foundation:       http / tokio / serde / bytes
```

## 4. The Four Core Primitives

### 4.1 Typed Route, Action, Query & Stream Contracts (`octara-durable-contract`)

- **Explicit Contract Traits** instead of body-stripping proc-macros:
  - `Query`: typed read endpoint (`GET`).
  - `Action`: typed write/mutation endpoint (`POST`).
  - `EventStream`: typed server-pushed stream (`SSE` / `WebSocket`) with `Cursor` support for resumability.
  - `IslandSpec`: named interactive island contract with typed `Props` serialized by the server and deserialized by the client.
- **Explicit `CachePolicy`**: every route/loader declares `NoStore`, `Public { max_age_secs, stale_while_revalidate_secs }`, or `Private { max_age_secs }`.
- **`CapabilityManifest`**: compile-time/registration-time introspection table describing all registered routes, actions, streams, and durable object namespaces. External tools (OpenAPI, MCP, A2A Agent Cards) project from this manifest without duplicating definitions.

### 4.2 Explicit Nested Routing & Parallel Layout Loading (`octara-durable-server`)

- Routes are assembled in explicit Rust code (`Router::new().layout(...).scope(...).page(...)`).
- When a request matches `/dashboard/projects/{id}`, the server executes all matched `Layout::load` and `Page::load` futures **in parallel**, merges `Head` metadata from outer to inner, applies explicit `CachePolicy`, and renders the resulting `Document` with optional `IslandSlot` markers.
- An in-process `TestApp` allows deterministic, zero-port, zero-browser testing of full HTML rendering, island prop extraction, typed actions, and streams.

### 4.3 Pluggable Durable Objects (`octara-durable-object`)

- **Virtual Single-Writer Actor**: Every `(namespace, key)` pair (`ObjectId`) resolves to at most one active single-writer instance at a time, eliminating distributed locks for per-entity consistency.
- **Lifecycle**:
  - `on_start(id, storage)` restores state from `ObjectStorage` (KV / SQLite).
  - `on_command(cmd, ctx)` handles strongly typed commands serially.
  - `on_alarm(ctx)` fires scheduled alarms.
- **Realtime Fan-out**: `ObjectCtx` broadcasts typed `Event` values to attached SSE/WebSocket subscribers with monotonic sequence cursors for resume.
- **Runtime Portability**:
  - Default native backend: in-process Tokio single-writer actor registry with pluggable `ObjectStorage` (in-memory for tests, SQLite WAL for single-binary production).
  - Future backends: clustered `ObjectLocator` forwarding and Cloudflare Durable Objects (`wasm32`) adapter.

### 4.4 UI-Agnostic Streaming Document & Island Protocol

- The server emits semantic HTML + `<head>` + explicit cache headers.
- Interactive islands are emitted as standard HTML containers:
  ```html
  <div data-octara-island="chat-box" data-octara-props='{"roomId":"42"}'>
    <!-- Optional SSR fallback markup to prevent CLS -->
  </div>
  ```
- Static pages ship **0 KB WASM**. Pages with islands load a lightweight native ES module (`wasm-bindgen --target web`) that mounts `octara-host-web` (or any custom mount handler) into each matching container.

## 5. Mesh-Ready Extension Points

Without specializing the core for agents, three general properties make distributed service/agent meshes (such as Google's A2A / Agent Mesh) a thin upper-layer crate:

1. **Location-transparent `ObjectLocator`**: local actor calls, cluster forwarding, and remote HTTP/SSE peer calls share one addressing model.
2. **`CapabilityManifest` introspection**: registered actions, streams, and durable objects can be projected into OpenAPI, `/.well-known/agent.json`, or MCP tools automatically.
3. **Shared Human + Machine Surface**: an `octara-host-web` island and an external HTTP/SSE peer can observe and drive the exact same `DurableObject`.
