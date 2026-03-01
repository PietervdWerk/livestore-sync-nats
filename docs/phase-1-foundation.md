# Phase 1 — Foundation & Protocol Discovery

## Goal

Stand up the minimal viable project skeleton: a NATS JetStream server, a compiling Rust binary with a health endpoint and a raw WebSocket echo, and a Docker Compose environment that brings both up together. No business logic yet — the purpose is to get the toolchain, project layout, and local dev loop working, and to capture real LiveStore wire frames for use as test fixtures in Phase 2.

---

## Repository Layout (after this phase)

```
livestore-sync-nats/
├── server/
│   ├── Cargo.toml
│   └── src/
│       ├── main.rs          # axum server + router
│       └── ws_handler.rs    # WebSocket upgrade, raw frame logger
├── docker-compose.yml
├── .env.example
└── docs/
    └── phase-1-foundation.md
```

---

## Steps

### Step 1.1 — Docker Compose with NATS JetStream

**Goal:** A single `docker compose up` command starts NATS with JetStream enabled and its HTTP monitoring port exposed.

**Implementation:**
- Create `docker-compose.yml` at the repo root.
- Use the official `nats:latest` image.
- Pass `-js` to enable JetStream.
- Expose port `4222` (client connections) and `8222` (HTTP monitoring).
- Add a health check using the `/healthz` monitoring endpoint.

**Acceptance Criteria:**
- `docker compose up nats` exits with no errors.
- `curl -sf http://localhost:8222/healthz` returns `{"status":"ok"}`.
- `curl -sf http://localhost:8222/jsz` returns a JSON object containing `"config"` (confirms JetStream is active).
- No streams exist yet: `curl -sf http://localhost:8222/jsz?streams=1` returns `"streams": null` or `"num_streams": 0`.

**Tests:**
- This step has no automated test. Acceptance is verified manually and via the Docker health check definition in the compose file itself (used by Step 1.5).

---

### Step 1.2 — Rust Project Scaffold

**Goal:** A Rust binary crate that compiles cleanly with all required dependencies declared.

**Implementation:**
- Create `server/Cargo.toml` as a binary crate.
- Declare dependencies:
  - `axum` (web framework + WebSocket upgrade)
  - `tokio` with `full` features (async runtime)
  - `async-nats` (NATS client with JetStream support)
  - `serde` + `serde_json` (JSON serialisation)
  - `tracing` + `tracing-subscriber` (structured logging)
  - `tower-http` with `cors` + `trace` features (middleware)
  - `uuid` with `v4` + `serde` features (backendId generation)
- Create `server/src/main.rs` with a `main()` that does nothing yet other than print "starting".

**Acceptance Criteria:**
- `cargo build` in `server/` completes with no errors or warnings.
- `cargo clippy -- -D warnings` in `server/` passes with no warnings.
- Running the binary prints "starting" and exits cleanly.

**Tests:**
- `cargo test` in `server/` passes (zero tests, zero failures — the baseline).

---

### Step 1.3 — Health Check Endpoint

**Goal:** The server exposes `GET /health` that returns `200 OK` with a JSON body, used by Docker and load balancers to confirm the process is alive.

**Implementation:**
- In `main.rs`, build an `axum::Router` with a single route: `GET /health`.
- Handler returns `Json(serde_json::json!({ "status": "ok" }))` with HTTP 200.
- Bind to `0.0.0.0:3000` (port configurable via `PORT` env var, default `3000`).
- Structured log line at `INFO` level on startup: `"server listening on 0.0.0.0:{port}"`.

**Acceptance Criteria:**
- `curl -sf http://localhost:3000/health` returns HTTP 200 with body `{"status":"ok"}`.
- Server logs include the startup line with the port.
- Any path other than `/health` returns HTTP 404.

**Tests:**

*Unit/integration (Rust — `server/src/main.rs` or `server/tests/health.rs`):*
```
test_health_returns_200
  Spin up the axum router on a random port using axum::serve with a TcpListener bound to port 0.
  Send GET /health.
  Assert: status == 200, body parses as JSON, body["status"] == "ok".

test_unknown_path_returns_404
  Same setup.
  Send GET /nonexistent.
  Assert: status == 404.
```

**Coverage target:** 100% of `main.rs` lines exercised (excluding the `#[tokio::main]` entrypoint, which is exempt as it only wires the runtime).

---

### Step 1.4 — WebSocket Upgrade & Raw Frame Logger

**Goal:** The server upgrades `GET /` (with `?storeId=X&transport=ws`) to a WebSocket connection and logs every incoming frame as a structured log entry. This lets a real LiveStore client connect so raw frames can be captured for Phase 2 fixtures.

**Implementation:**
- Create `server/src/ws_handler.rs`.
- Add route `GET /` to the router in `main.rs`.
- Handler:
  1. Parse `storeId` and `transport` from query params. If `transport != "ws"`, return HTTP 400.
  2. If `storeId` is absent or empty, return HTTP 400.
  3. Perform WebSocket upgrade via `axum::extract::WebSocketUpgrade`.
  4. In the async WS callback, loop over incoming messages:
     - For each `Message::Text(s)`, log at `DEBUG`: `ws_frame_received storeId={storeId} type=text len={len} body={s}`.
     - For each `Message::Binary(b)`, log at `DEBUG`: `ws_frame_received storeId={storeId} type=binary len={len}`.
     - For `Message::Close(_)`, break the loop.
     - For `Message::Ping(data)`, send `Message::Pong(data)` (WebSocket protocol keepalive, distinct from Effect-RPC ping).
- Do not send any messages to the client yet (other than Pong). The client will eventually time out or close — that is acceptable at this phase.

**Acceptance Criteria:**
- Connecting `websocat "ws://localhost:3000?storeId=test&transport=ws"` opens a connection (no immediate close from server).
- Sending any text message from `websocat` causes a log line to appear in the server output containing `ws_frame_received` and `storeId=test`.
- `GET /?transport=http` returns HTTP 400.
- `GET /` with no `storeId` returns HTTP 400.
- `GET /` with no `transport` returns HTTP 400.

**Tests:**

*Unit/integration (Rust):*
```
test_ws_upgrade_succeeds
  Bind axum on random port.
  Connect via tokio-tungstenite WebSocket client to /?storeId=test&transport=ws.
  Assert: handshake succeeds (no error).

test_ws_missing_store_id_returns_400
  HTTP GET /?transport=ws (no storeId).
  Assert: status == 400.

test_ws_wrong_transport_returns_400
  HTTP GET /?storeId=test&transport=http.
  Assert: status == 400.

test_ws_missing_transport_returns_400
  HTTP GET /?storeId=test.
  Assert: status == 400.

test_ws_echo_frame_logged  (tracing test using tracing-test crate)
  Connect WebSocket client.
  Send a text message "hello".
  Assert: a log entry matching "ws_frame_received" and "storeId=test" is emitted.
```

**Coverage target:** 100% of `ws_handler.rs`.

---

### Step 1.5 — Docker Compose: Full Stack

**Goal:** `docker compose up` starts both NATS and the Rust server; the server's health endpoint is reachable from the host; NATS is reachable from within the Rust container.

**Implementation:**
- Add a `server` service to `docker-compose.yml` that:
  - Builds from `./server` using the `Cargo.toml` at that path (multi-stage Dockerfile: builder + slim runtime).
  - Exposes port `3000`.
  - Sets env vars: `PORT=3000`, `NATS_URL=nats://nats:4222`.
  - Depends on `nats` with a health-check condition.
  - Has its own health check: `curl -sf http://localhost:3000/health`.
- Create `server/Dockerfile` (multi-stage):
  - Stage 1 (`builder`): `rust:latest`, copy source, `cargo build --release`.
  - Stage 2 (`runtime`): `debian:bookworm-slim`, copy binary, expose 3000, set entrypoint.
- Create `.env.example` documenting all env vars (`PORT`, `NATS_URL`, `JWT_SECRET`).

**Acceptance Criteria:**
- `docker compose up --build -d` starts both containers without errors.
- `docker compose ps` shows both `nats` and `server` as `healthy`.
- `curl -sf http://localhost:3000/health` returns `{"status":"ok"}` from the host.
- `docker compose logs server` contains `"server listening on 0.0.0.0:3000"`.
- `docker compose down` cleanly stops and removes containers.

**Tests:**

*Testcontainers integration test (Rust — `server/tests/docker_compose.rs`):*

> **Note:** For Phase 1, Docker Compose integration is verified manually. Starting from Phase 3, testcontainers-based tests will spin up NATS programmatically. The Compose file is smoke-tested via CI (a separate `docker compose up --wait` step in the pipeline).

---

## Coverage & Quality Requirements

| Requirement | Target |
|---|---|
| Line coverage (`cargo-llvm-cov`) | 100% of non-`main` source lines |
| Clippy warnings | Zero (`-D warnings`) |
| `cargo fmt` | No diff |
| Test command | `cargo test` passes |
| Manual smoke test | All acceptance criteria above verified against `docker compose up` |

---

## Definition of Done

- [ ] `docker compose up --build` starts NATS (healthy) and Rust server (healthy).
- [ ] `curl localhost:8222/jsz` confirms JetStream active.
- [ ] `curl localhost:3000/health` returns 200.
- [ ] Connecting a LiveStore test app (or `websocat`) to `ws://localhost:3000?storeId=test&transport=ws` shows `ws_frame_received` log lines.
- [ ] `cargo test` passes with zero failures.
- [ ] `cargo llvm-cov` reports 100% line coverage on non-entrypoint source.
- [ ] `cargo clippy -- -D warnings` passes.
- [ ] `cargo fmt --check` passes.
- [ ] At least three real LiveStore wire frames captured and saved to `server/tests/fixtures/` for use in Phase 2.
