# livestore-sync-nats — Project Overview

A self-hosted LiveStore sync backend: a stateless Rust server backed by NATS JetStream, replacing `@livestore/sync-cf` (Cloudflare Workers + Durable Objects).

---

## Architecture

```
Browser (LiveStore web worker)
  │  WebSocket  ws://<host>?storeId=X&transport=ws&payload=<jwt-json>
  │  Protocol: Effect-RPC over JSON WebSocket frames
  ▼
Rust Server  (axum + tokio)
  │  1. Parse storeId + payload from query params
  │  2. Validate JWT from payload.authToken  ──── rejects with HTTP 401 if invalid
  │  3. Translate Push/Pull RPC ↔ NATS JetStream
  ▼
NATS JetStream
  │  One stream per storeId: EVENTS_<storeId>
  │  Subject: events.<storeId>
  │  Push:  publish with Nats-Expected-Last-Subject-Sequence (OCC)
  │  Pull:  ephemeral ordered consumer, fetch from cursor
  │  Live:  persistent ordered consumer, forward to WS as events arrive
```

---

## Why Not Expose NATS Directly to Browsers?

NATS auth (tokens, NKeys, JWTs) is designed for trusted server-side services. Exposing NATS to browser clients means:
1. Any credential sent to the browser is fully visible to the user.
2. NATS cannot enforce per-user write restrictions without a complex NKey/JWT operator setup.
3. Browsers do not speak the NATS WebSocket protocol — they expect the LiveStore Effect-RPC protocol.

The Rust server is the correct auth and protocol boundary.

---

## Repository Layout

```
livestore-sync-nats/
├── docs/
│   ├── overview.md                    ← you are here
│   ├── phase-1-foundation.md
│   ├── phase-2-protocol-decoding.md
│   ├── phase-3-nats-persistence.md
│   ├── phase-4-authentication.md
│   ├── phase-5-typescript-client.md
│   └── phase-6-live-push.md
├── server/                            ← Rust binary
│   ├── Cargo.toml
│   ├── Dockerfile
│   └── src/
│       ├── main.rs
│       ├── config.rs
│       ├── auth.rs
│       ├── proto.rs
│       ├── nats.rs
│       └── rpc/
│           ├── mod.rs
│           ├── push.rs
│           └── pull.rs
├── packages/
│   └── client/                        ← TypeScript npm package
│       ├── package.json
│       ├── tsconfig.json
│       └── src/
│           └── index.ts
├── docker-compose.yml
└── .env.example
```

---

## Phase Summary

| Phase | What is Built | Entry Point | Exit Condition |
|---|---|---|---|
| **1** | Docker Compose (NATS + Rust), health endpoint, raw WS frame logger | `docker compose up` | Both containers healthy; real LiveStore WS frames captured as fixtures |
| **2** | Effect-RPC protocol parsing, Ping/Pong, stub Push/Pull handlers | `cargo test` | LiveStore app connects, opens store, commits mutations (not persisted) |
| **3** | NATS JetStream persistence, OCC push, cursor-based pull, backendId | `cargo test --features integration` | Events survive restart; OCC conflict test passes; two tabs see each other's mutations after re-pull |
| **4** | JWT validation, auth gate on WS upgrade, `JWT_SECRET` config | `cargo test` | Invalid/expired JWT → HTTP 401; valid JWT → full sync works |
| **5** | `makeNatsSync` TypeScript package, token injection, build output | `bun test` | `todomvc` example syncs with `makeNatsSync` pointing at Rust server |
| **6** | Live NATS subscription, server → client push, Interrupt handling, backpressure | `cargo test` | Two browser tabs sync in real-time (< 500ms); slow client disconnected cleanly |

---

## Protocol Reference

### WebSocket URL Format

```
ws://localhost:3000?storeId=<storeId>&transport=ws&payload=<uri-encoded-json>
```

`payload` is a URI-encoded JSON object. Minimum required content:
```json
{ "authToken": "<jwt>" }
```

### Effect-RPC Wire Format

All messages are UTF-8 JSON WebSocket text frames.

**Client → Server:**
| `_tag` | Purpose | Key fields |
|---|---|---|
| `Request` | Push or Pull RPC call | `id`, `tag` (`SyncWsRpc.Push` or `SyncWsRpc.Pull`), `payload` |
| `Interrupt` | Cancel a streaming Pull | `requestId` |
| `Ping` | Keepalive | — |

**Server → Client:**
| `_tag` | Purpose | Key fields |
|---|---|---|
| `Response` | Push result or Pull completion | `id`, `value` (`Success`/`Failure`) |
| `Chunk` | One batch of events in a Pull stream | `id`, `value` (PullResponse) |
| `End` | End of a Pull stream | `id` |
| `Pong` | Keepalive response | — |

### Event Format (`LiveStoreEvent.Global.Encoded`)

```json
{
  "name": "todoCreated-v1",
  "args": { "id": "abc", "text": "Buy milk" },
  "seqNum": 5,
  "parentSeqNum": 4,
  "clientId": "client-xyz",
  "sessionId": "session-123"
}
```

### OCC Guarantee

Each push batch is published to NATS with the `Nats-Expected-Last-Subject-Sequence` header set to the sequence number of the last known event. NATS enforces this atomically. If two clients race, exactly one wins; the loser receives `InvalidPushError` and must re-pull and retry.

---

## Testing Strategy

### Philosophy

Every phase targets **100% line coverage** on all new and modified source files. Coverage is not a bureaucratic metric here — each line of business logic in a sync server has a meaningful failure mode (OCC race, auth bypass, missing event, duplicate event, memory leak), and an uncovered line is an unproven contract.

### Tooling

| Tool | Purpose |
|---|---|
| `cargo test` | All Rust unit + integration tests |
| `cargo-llvm-cov` | Line + branch coverage reporting |
| `testcontainers-rs` | Spin up real NATS containers in Rust tests (no mocking) |
| `cargo criterion` | Throughput benchmarks (events/sec) |
| `bun test` | TypeScript unit tests |
| `bun --coverage` | TypeScript branch coverage |

### Test Layers

```
Unit tests (no I/O)
  ├── Serde round-trips for all proto types
  ├── JWT validation logic
  ├── OCC conflict detection
  └── TypeScript: makeNatsSync token injection

Integration tests (real NATS via testcontainers)
  ├── Stream creation idempotency
  ├── Sequential push + pull correctness
  ├── OCC race: two concurrent pushers
  ├── Cursor-based paging
  ├── backendId stability across reconnects
  └── Live subscription: publish → stream yields

End-to-end tests (full WS stack + NATS)
  ├── WS auth: valid/invalid JWT
  ├── Push + Pull via real WS connection
  ├── Live pull: event delivery latency
  └── Interrupt: clean subscription teardown

Load tests
  ├── Push throughput: ≥ 5,000 events/sec (sequential, single store)
  ├── 50 concurrent clients on different stores
  ├── OCC correctness under concurrency
  ├── 100-client fanout: p99 < 500ms
  └── Connection churn: no consumer leaks
```

### Coverage Targets per Phase

| Phase | Files | Target |
|---|---|---|
| 1 | `main.rs` (non-entrypoint), `ws_handler.rs` | 100% lines |
| 2 | `proto.rs`, `rpc/push.rs`, `rpc/pull.rs` | 100% lines |
| 3 | `nats.rs`, `rpc/push.rs` (updated), `rpc/pull.rs` (updated), `config.rs` | 100% lines |
| 4 | `auth.rs`, auth paths in `ws_handler.rs` | 100% lines |
| 5 | `packages/client/src/index.ts` | 100% branches |
| 6 | `nats::live_subscribe`, live path in `rpc/pull.rs`, interrupt handling | 100% lines |

---

## Quick Start (after all phases complete)

```bash
# 1. Clone and start the stack
git clone https://github.com/yourorg/livestore-sync-nats
cd livestore-sync-nats
cp .env.example .env      # Set JWT_SECRET
docker compose up --build -d

# 2. Generate a dev JWT (example using jwt-cli)
jwt encode --secret dev-secret-change-me --exp '+1h' '{}'

# 3. Use in your LiveStore app
# packages/client/src/livestore.worker.ts
import { makeNatsSync } from 'livestore-sync-nats'
import { makeWorker } from '@livestore/adapter-web/worker'
import { schema } from './schema.ts'

makeWorker({
  schema,
  sync: {
    backend: makeNatsSync({
      url: 'ws://localhost:3000',
      authToken: () => localStorage.getItem('access_token') ?? '',
    }),
  },
})
```

---

## Key Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Transport | WebSocket only | `makeWsSync` already handles reconnect/ping/chunking; no benefit to duplicating HTTP polling |
| Multi-tenancy | One JetStream stream per `storeId` | Clean isolation, easy replay, no cross-store queries needed |
| OCC mechanism | `Nats-Expected-Last-Subject-Sequence` header | NATS-native atomic CAS; no distributed lock needed |
| Client package | Thin wrapper over `@livestore/sync-cf` | Reuses battle-tested transport; ~30 lines vs ~400 |
| Auth | JWT HS256 in `payload.authToken` | Compatible with any standard auth system; matches LiveStore's payload pattern |
| `backendId` | NATS KV-persisted UUID | Clients detect data wipes and re-pull; survives server restarts |
| NATS consumer type (live pull) | Ordered push consumer per client | Simplest model; NATS handles delivery ordering and flow control |
| Slow client protection | Bounded MPSC channel + disconnect after 10 drops | Prevents one slow client from blocking the Tokio task or accumulating unbounded messages |
