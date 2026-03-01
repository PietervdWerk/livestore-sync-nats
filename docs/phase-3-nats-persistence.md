# Phase 3 — NATS JetStream Persistence

## Goal

Replace the stub Push and Pull handlers with real NATS JetStream storage. After this phase, events survive server restarts, ordering is globally enforced via Optimistic Concurrency Control (OCC), and clients can re-pull their full history from any sequence number. All tests use testcontainers-rs to spin up a real NATS server, so no mocking of the NATS client is needed — the integration tests prove the exact behaviour a production client will see.

---

## Background: JetStream Design Decisions

### Stream-per-storeId

Each `storeId` gets its own JetStream stream:
- Stream name: `EVENTS_<storeId>` (dots in storeId replaced with `_` since dots are special in NATS subject syntax)
- Subject: `events.<storeId>`
- Storage: `File` (survives restarts)
- Retention: `Limits` (keep all messages — no TTL or size cap)
- `MaxMsgsPerSubject`: `-1` (unlimited)
- Replicas: `1` (single node for now)

Streams are created on first use and are idempotent (identical config on re-creation is a no-op in NATS).

### OCC via `Nats-Expected-Last-Subject-Sequence`

NATS JetStream supports server-side compare-and-set via the `Nats-Expected-Last-Subject-Sequence` header:
- On a fresh subject (no prior messages): send `Nats-Expected-Last-Subject-Sequence: 0`.
- After sequence N: send `Nats-Expected-Last-Subject-Sequence: N`.
- If another writer published between reading the head and our publish, NATS returns error code `10071` (`wrong last msg sequence`), which maps to `InvalidPushError` returned to the client.

### Event encoding in NATS

Each LiveStore event is stored as a single NATS message:
- Subject: `events.<storeId>`
- Payload: the `LiveStoreEvent` JSON (the exact `LiveStoreEvent.Global.Encoded` object)
- The NATS sequence number of a message becomes the authoritative `seqNum` for that event (the client-supplied `seqNum` must match; if it does not, the push is rejected before publishing).

### Pull implementation

Pull uses an ephemeral ordered push consumer created per-request:
- `deliver_policy`: `ByStartSequence` at `cursor + 1` (or `All` for a fresh pull from sequence 0).
- `ack_policy`: `None` (fire-and-forget delivery).
- Fetch up to 100 messages, set `pageInfo` to `MoreUnknown` if 100 were returned and `NoMore` otherwise.
- Consumer is deleted after the fetch completes (ephemeral — auto-cleaned up by NATS anyway).

### `backendId`

The `backendId` is a stable UUID that identifies this server's NATS data. It is generated once on first startup and stored in a NATS KV bucket (`SYNC_META`, key `backendId`). On restart, the same `backendId` is reloaded. If the KV bucket is wiped, a new `backendId` is generated. When a client reconnects and the `backendId` in its Pull cursor differs from the server's current `backendId`, the client knows to re-pull from sequence 0.

---

## Repository Changes (after this phase)

```
server/src/
├── main.rs              (updated: inject NatsClient into axum State)
├── config.rs            (updated: NATS_URL added)
├── nats.rs              (new: all NATS/JetStream helpers)
└── rpc/
    ├── push.rs          (updated: real publish with OCC)
    └── pull.rs          (updated: real JetStream fetch)
server/tests/
└── nats_integration.rs  (new: testcontainers-based integration tests)
Cargo.toml               (updated: add testcontainers, async-nats)
```

---

## Steps

### Step 3.1 — NATS Client Initialisation

**Goal:** On startup, the server connects to NATS, loads or generates the `backendId`, and injects both into axum's shared `State`.

**Implementation:**

Create `server/src/config.rs`:
```rust
pub struct Config {
    pub port: u16,          // env PORT, default 3000
    pub nats_url: String,   // env NATS_URL, default "nats://localhost:4222"
    pub jwt_secret: String, // env JWT_SECRET, default "dev-secret-change-me"
}
impl Config {
    pub fn from_env() -> Self { ... }
}
```

Create `server/src/nats.rs` — function `connect(nats_url: &str) -> anyhow::Result<async_nats::Client>`:
- Calls `async_nats::connect(url).await`.
- On success, logs `nats_connected url={}`.
- On failure, returns a descriptive error.

Function `get_or_create_backend_id(js: &jetstream::Context) -> anyhow::Result<String>`:
- Creates KV bucket `SYNC_META` if it does not exist (history=1).
- Tries to get key `backendId`.
- If absent, generates a UUID v4, stores it, returns it.
- Logs `backend_id_loaded id={}` or `backend_id_created id={}`.

Update `main.rs`:
- Call `Config::from_env()`.
- Call `nats::connect(&config.nats_url).await?`.
- Build `jetstream::Context` from the NATS client.
- Call `nats::get_or_create_backend_id(&js).await?`.
- Store `(async_nats::Client, jetstream::Context, String)` in axum `Arc<AppState>`.

**Acceptance Criteria:**
- Server starts and logs `nats_connected` and `backend_id_loaded` (or `backend_id_created`).
- Restarting the server with the same NATS instance reloads the same `backendId` (does not generate a new one).
- If NATS is unreachable, the server exits with a clear error message (not a panic).

**Tests:**

*Testcontainers integration test — `server/tests/nats_integration.rs`:*
```
test_nats_connect_success
  Start NATS container with JetStream via testcontainers.
  Call nats::connect(container_url).
  Assert: Ok result.

test_backend_id_stable_across_calls
  Start NATS container.
  Call get_or_create_backend_id twice on same JS context.
  Assert: both return the same UUID string.

test_backend_id_survives_reconnect
  Start NATS container.
  Call get_or_create_backend_id → store id1.
  Drop client, reconnect to same NATS.
  Call get_or_create_backend_id → store id2.
  Assert: id1 == id2.
```

*Unit test:*
```
test_config_defaults
  Unset all env vars.
  Config::from_env().
  Assert: port == 3000, nats_url == "nats://localhost:4222".

test_config_from_env
  Set PORT=4000, NATS_URL=nats://other:4222.
  Config::from_env().
  Assert: port == 4000, nats_url == "nats://other:4222".
```

---

### Step 3.2 — Stream Management (`ensure_stream`)

**Goal:** Create a per-storeId JetStream stream on first use; repeated calls with the same storeId are idempotent.

**Implementation:**

In `nats.rs`, function `ensure_stream(js: &jetstream::Context, store_id: &str) -> anyhow::Result<()>`:
- Derive stream name: `format!("EVENTS_{}", store_id.replace('.', "_"))`.
- Subject: `format!("events.{}", store_id)`.
- Call `js.get_or_create_stream(StreamConfig { ... })`.
- Log `stream_ensured name={} subject={}`.

**Acceptance Criteria:**
- Calling `ensure_stream` for `"my-store"` creates stream `EVENTS_my-store` with subject `events.my-store`.
- Calling it again for the same storeId does not error.
- Stream persists across NATS restarts (assuming the NATS data volume is not wiped).
- A storeId containing a dot (e.g. `"a.b"`) produces stream name `EVENTS_a_b`.

**Tests:**
```
test_ensure_stream_creates_stream
  Start NATS container.
  Call ensure_stream(js, "test-store").
  Call js.get_stream("EVENTS_test-store").
  Assert: Ok (stream exists).
  Assert: stream subjects == ["events.test-store"].

test_ensure_stream_idempotent
  Call ensure_stream twice for same storeId.
  Assert: both calls succeed, stream exists once.

test_ensure_stream_dot_in_store_id
  Call ensure_stream(js, "team.alpha").
  Assert: stream name == "EVENTS_team_alpha".
  Assert: stream subject == "events.team.alpha".

test_ensure_stream_different_store_ids
  ensure_stream for "store-A" and "store-B".
  Assert: two separate streams exist.
```

---

### Step 3.3 — Head Sequence Query (`get_head_seq`)

**Goal:** Return the current last sequence number for a subject, which the Push handler uses to set the OCC header.

**Implementation:**

In `nats.rs`, function `get_head_seq(js: &jetstream::Context, store_id: &str) -> anyhow::Result<u64>`:
- Call `js.get_stream(stream_name).await?.info().await?`.
- Extract `state.last_sequence` from the stream info.
- Return `0` if the stream is empty (`last_sequence == 0`).

**Acceptance Criteria:**
- Returns `0` for a freshly created stream.
- Returns `N` after N events have been published.
- Returns the same value if called multiple times with no intervening writes.

**Tests:**
```
test_get_head_seq_empty_stream
  ensure_stream, then get_head_seq.
  Assert: == 0.

test_get_head_seq_after_one_publish
  ensure_stream.
  Publish one message directly to NATS.
  get_head_seq.
  Assert: == 1.

test_get_head_seq_after_three_publishes
  Publish 3 messages.
  Assert: get_head_seq == 3.
```

---

### Step 3.4 — Push Handler with OCC (`publish_events`)

**Goal:** Accept a batch of LiveStore events, validate sequence continuity, publish each to JetStream with the `Nats-Expected-Last-Subject-Sequence` header, and return `InvalidPushError` on any OCC conflict.

**Implementation:**

In `nats.rs`, function:
```rust
pub async fn publish_events(
    js: &jetstream::Context,
    store_id: &str,
    events: &[LiveStoreEvent],
) -> Result<(), PushError>
```

Where `PushError` is:
```rust
pub enum PushError {
    OccConflict { expected: u64, actual: u64 },
    NatsError(async_nats::Error),
    EmptyBatch,
    SequenceGap { event_seq: u64, expected_seq: u64 },
}
```

Logic:
1. Return `PushError::EmptyBatch` if `events.is_empty()`.
2. Call `get_head_seq` to get current head `H`.
3. Validate `events[0].seqNum == H + 1`. If not, return `PushError::SequenceGap`.
4. Validate each subsequent event: `events[i].seqNum == events[i-1].seqNum + 1`.
5. For each event at index `i`:
   - Set header `Nats-Expected-Last-Subject-Sequence: H + i` (0 for first event).
   - Publish JSON of the event to `events.<storeId>`.
   - If NATS returns error code `10071`, return `PushError::OccConflict`.
6. Log `events_published store_id={} count={} head_after={}`.

Update `rpc/push.rs` to call `publish_events` and map `PushError` to an RPC Failure response.

**Acceptance Criteria:**
- Publishing a valid batch of 3 events with `seqNum` 1, 2, 3 to an empty store succeeds.
- Publishing with `seqNum` starting at 1 when head is already 3 returns `InvalidPushError`.
- Two goroutines (Tokio tasks) racing to publish event `seqNum=1` to an empty store: exactly one succeeds, one gets `OccConflict`.
- Publishing an empty batch returns `InvalidPushError` (empty batch is disallowed).
- Publishing events with a gap in sequence numbers (e.g. 1, 3) returns `SequenceGap`.

**Tests:**
```
test_publish_events_empty_store_single_event
  ensure_stream.
  publish_events with 1 event (seqNum=1).
  Assert: Ok.
  Assert: get_head_seq == 1.

test_publish_events_sequential_batch
  Publish event seqNum=1, then publish event seqNum=2.
  Assert: both succeed.
  Assert: head == 2.

test_publish_events_multi_event_batch
  publish_events with [seqNum=1, seqNum=2, seqNum=3].
  Assert: Ok.
  Assert: head == 3.

test_publish_events_occ_conflict
  Publish seqNum=1 directly to NATS (bypassing push handler, head=1).
  publish_events with seqNum=1 (client thinks head=0).
  Assert: Err(PushError::OccConflict).

test_publish_events_concurrent_race
  Publish nothing. head=0.
  Spawn two Tokio tasks simultaneously, both call publish_events with seqNum=1.
  Assert: exactly one Ok, one OccConflict.

test_publish_events_empty_batch
  publish_events with empty vec.
  Assert: Err(PushError::EmptyBatch).

test_publish_events_sequence_gap
  publish_events with [seqNum=1, seqNum=3] (gap).
  Assert: Err(PushError::SequenceGap).

test_push_rpc_returns_ack_on_success  (integration: full WS → NATS)
  Start NATS container + axum server.
  Connect WS. Send Push request with 1 event.
  Assert: receive Success Response.
  Assert: NATS stream has 1 message.

test_push_rpc_returns_error_on_conflict  (integration)
  Publish seqNum=1 directly. Then send Push RPC for seqNum=1.
  Assert: receive Failure Response with _tag=="InvalidPushError".
```

---

### Step 3.5 — Pull Handler with JetStream Fetch

**Goal:** Serve historical events from JetStream starting from the cursor sequence, with correct `pageInfo` pagination.

**Implementation:**

In `nats.rs`, function:
```rust
pub async fn fetch_events(
    js: &jetstream::Context,
    store_id: &str,
    from_seq: u64,       // 0 = fetch from the very beginning
    max: usize,          // max events to return (default 100)
) -> anyhow::Result<(Vec<LiveStoreEvent>, bool)>  // (events, has_more)
```

Logic:
1. Call `ensure_stream` (idempotent).
2. Create an ephemeral ordered consumer with `deliver_policy = ByStartSequence(from_seq + 1)` (or `All` if `from_seq == 0`). Use `ack_policy = None`.
3. Fetch `max + 1` messages. If `max + 1` returned → `has_more = true`, return first `max`. Otherwise `has_more = false`.
4. Deserialise each NATS message payload as `LiveStoreEvent`.
5. Return `(events, has_more)`.

Update `rpc/pull.rs` to:
- Call `fetch_events(js, store_id, cursor_seq, 100)`.
- Build `PullResponsePayload { batch, pageInfo: if has_more { MoreUnknown } else { NoMore }, backendId }`.
- Send `Chunk` then `End`.

**Acceptance Criteria:**
- Pulling from an empty store returns an empty batch with `pageInfo = NoMore`.
- After pushing 5 events, pulling from seq 0 returns all 5 with `pageInfo = NoMore`.
- After pushing 150 events, pulling from seq 0 returns 100 with `pageInfo = MoreUnknown`.
- Pulling from seq 50 (on a 150-event store) returns 100 with `pageInfo = MoreUnknown`.
- Pulling from seq 140 returns 10 with `pageInfo = NoMore`.
- The event data in the pull response is byte-for-byte identical to what was pushed.

**Tests:**
```
test_fetch_events_empty_store
  ensure_stream. fetch_events(js, "s", 0, 100).
  Assert: events == [], has_more == false.

test_fetch_events_all_fit
  Push 5 events. fetch_events(from_seq=0, max=100).
  Assert: events.len() == 5, has_more == false.

test_fetch_events_pagination
  Push 150 events. fetch_events(from_seq=0, max=100).
  Assert: events.len() == 100, has_more == true.

test_fetch_events_from_cursor
  Push 10 events. fetch_events(from_seq=5, max=100).
  Assert: events.len() == 5 (events 6–10), has_more == false.
  Assert: events[0].seqNum == 6.

test_fetch_events_data_integrity
  Push event with name="created", args={"id":"x"}.
  fetch_events.
  Assert: event.name == "created", event.args == {"id":"x"}.

test_pull_rpc_empty_store  (integration)
  Start NATS + axum. Send Pull RPC.
  Assert: Chunk with batch=[], pageInfo=NoMore. Then End.

test_pull_rpc_after_push  (integration)
  Push 3 events. Send Pull RPC from cursor=0.
  Assert: Chunk with 3 events. Then End.

test_pull_rpc_cursor_respected  (integration)
  Push 5 events. Send Pull RPC with cursor seqNum=3.
  Assert: Chunk with 2 events (seqNum 4 and 5). Then End.

test_pull_rpc_data_survives_server_restart  (integration)
  Push 3 events. Restart axum server (keep NATS running). Pull from cursor=0.
  Assert: same 3 events returned.
```

---

### Step 3.6 — `backendId` Change Detection

**Goal:** Ensure clients detect a data wipe (new `backendId`) and re-pull from scratch rather than replaying stale local state.

**Implementation:**
- In the Pull RPC response, always include the server's current `backendId`.
- In the Push RPC request, the client sends its known `backendId` in the `backendId` field (as `EffectOption<BackendId>`).
- If the client's `backendId` is `Some(id)` and `id != server_backend_id`, reject the push with `InvalidPushError { message: "backend ID mismatch — re-pull required" }` and log `backend_id_mismatch`.

**Acceptance Criteria:**
- Pushing with the correct `backendId` succeeds.
- Pushing with a stale `backendId` (e.g. after a data wipe) returns `InvalidPushError`.
- Pushing with `backendId = None` (first-ever push from a new client) succeeds.
- Pull response always contains the current `backendId`.

**Tests:**
```
test_push_correct_backend_id_succeeds
  Push with backendId = Some(server_backend_id).
  Assert: success.

test_push_stale_backend_id_rejected
  Push with backendId = Some("old-uuid").
  Assert: Failure with message containing "backend ID mismatch".

test_push_none_backend_id_succeeds
  Push with backendId = None.
  Assert: success.

test_pull_response_includes_backend_id
  Pull. Assert: Chunk.value.backendId == server_backend_id.
```

---

## Testcontainers Setup

All integration tests in `server/tests/nats_integration.rs` and `server/tests/ws_protocol.rs` use the same helper:

```rust
// server/tests/common/mod.rs
use testcontainers::{clients::Cli, images::generic::GenericImage, Container};
use async_nats::Client;

pub struct NatsContainer<'a> {
    pub url: String,
    _container: Container<'a, GenericImage>,
}

impl<'a> NatsContainer<'a> {
    pub async fn start(docker: &'a Cli) -> Self {
        let container = docker.run(
            GenericImage::new("nats", "latest")
                .with_args(["-js".to_string()])
                .with_exposed_port(4222)
                .with_wait_for(WaitFor::message_on_stdout("Server is ready"))
        );
        let port = container.get_host_port_ipv4(4222);
        Self { url: format!("nats://localhost:{}", port), _container: container }
    }

    pub async fn client(&self) -> Client {
        async_nats::connect(&self.url).await.unwrap()
    }
}
```

Add to `server/Cargo.toml` under `[dev-dependencies]`:
```toml
testcontainers = "0.15"
```

---

## Load Tests

Create `server/benches/push_throughput.rs` using `criterion`:

```
bench_push_single_event_throughput
  Measure: events/sec for sequential single-event pushes to one storeId.
  Target: >= 5,000 events/sec on a local machine.

bench_push_100_event_batch_throughput
  Measure: batches/sec for 100-event push batches.
  Target: >= 200 batches/sec (20,000 events/sec equivalent).

bench_concurrent_push_10_stores
  10 Tokio tasks each pushing to a different storeId sequentially.
  Measure: total events/sec across all tasks.
  Target: >= 4,000 events/sec total (I/O bound by NATS).
```

Create `server/tests/load/concurrent_clients.rs`:
```
test_50_concurrent_clients_different_stores
  Spawn 50 Tokio tasks, each connecting a WS client to a unique storeId.
  Each task pushes 20 events sequentially.
  Assert: all 1,000 events persisted (verify via pull).
  Assert: no events from store A appear in store B's pull response.
  Assert: total time < 30 seconds.

test_occ_correctness_under_load
  10 tasks all competing to write to the same storeId.
  Retry on OccConflict until all 100 intended events are written (using retrying writer logic).
  Assert: exactly 100 events in the stream after all tasks complete.
  Assert: no gaps in seqNum 1..=100.
```

---

## Coverage & Quality Requirements

| Requirement | Target |
|---|---|
| Line coverage (`cargo-llvm-cov`) | 100% of `nats.rs`, `rpc/push.rs`, `rpc/pull.rs`, `config.rs` |
| Clippy warnings | Zero |
| `cargo fmt` | No diff |
| Test command | `cargo test` passes (unit + testcontainers integration) |
| Benchmark command | `cargo bench` runs without panic |
| Load test | `test_50_concurrent_clients_different_stores` passes |

---

## Definition of Done

- [ ] `cargo test` passes including all testcontainers integration tests.
- [ ] `cargo llvm-cov` reports 100% line coverage on all new/modified source files.
- [ ] Two browser tabs open a LiveStore app, each commits mutations; after a server restart, both tabs re-pull and see each other's mutations.
- [ ] Concurrent OCC conflict test passes: two concurrent pushers, exactly one wins.
- [ ] `test_50_concurrent_clients_different_stores` passes with no cross-store contamination.
- [ ] Push throughput benchmark shows >= 5,000 events/sec (single-event, sequential).
