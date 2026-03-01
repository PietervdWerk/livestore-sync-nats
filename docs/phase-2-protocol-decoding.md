# Phase 2 — Effect-RPC Protocol Decoding

## Goal

Parse the full LiveStore Effect-RPC WebSocket wire format in Rust, implement Ping/Pong keepalive, and return correct stub responses for Push and Pull so a real LiveStore client can connect, open a store, and commit mutations — even though nothing is persisted yet. All message type deserialisations must be proven correct using real wire frames captured in Phase 1.

---

## Background: The Wire Format

LiveStore's `@livestore/sync-cf` client speaks Effect-RPC over WebSocket. Messages are UTF-8 JSON frames. The envelope shapes are:

**Client → Server (Request):**
```json
{ "_tag": "Request", "id": "<uuid>", "tag": "SyncWsRpc.Push", "payload": { ... } }
{ "_tag": "Request", "id": "<uuid>", "tag": "SyncWsRpc.Pull", "payload": { ... } }
{ "_tag": "Interrupt", "requestId": "<uuid>" }
{ "_tag": "Ping" }
```

**Server → Client (Response):**
```json
{ "_tag": "Response", "id": "<uuid>", "value": { "_tag": "Success", "value": { ... } } }
{ "_tag": "Response", "id": "<uuid>", "value": { "_tag": "Failure", "error": { ... } } }
{ "_tag": "Chunk",    "id": "<uuid>", "value": { ... } }
{ "_tag": "End",      "id": "<uuid>" }
{ "_tag": "Pong" }
```

**Push payload (`SyncWsRpc.Push`):**
```json
{
  "storeId": "my-store",
  "payload": { "authToken": "..." },
  "batch": [
    {
      "name": "todoCreated-v1",
      "args": { "id": "abc", "text": "Buy milk" },
      "seqNum": 1,
      "parentSeqNum": 0,
      "clientId": "client-xyz",
      "sessionId": "session-123"
    }
  ],
  "backendId": { "_tag": "Some", "value": "backend-uuid" }
}
```

**Pull payload (`SyncWsRpc.Pull`):**
```json
{
  "storeId": "my-store",
  "payload": { "authToken": "..." },
  "cursor": { "_tag": "None" },
  "live": true
}
```
Cursor with value:
```json
{
  "cursor": {
    "_tag": "Some",
    "value": { "backendId": "backend-uuid", "eventSequenceNumber": 5 }
  }
}
```

**Push response (success):**
```json
{ "_tag": "Response", "id": "<request-uuid>", "value": { "_tag": "Success", "value": {} } }
```

**Pull response (streaming — one Chunk per batch, then End):**
```json
{ "_tag": "Chunk", "id": "<request-uuid>", "value": {
    "batch": [],
    "pageInfo": { "_tag": "NoMore" },
    "backendId": "backend-uuid"
}}
{ "_tag": "End", "id": "<request-uuid>" }
```

**Error response:**
```json
{ "_tag": "Response", "id": "<uuid>", "value": {
    "_tag": "Failure",
    "error": { "_tag": "InvalidPushError", "message": "OCC conflict" }
}}
```

---

## Repository Changes (after this phase)

```
server/src/
├── main.rs              (updated: routes to proto-aware ws_handler)
├── ws_handler.rs        (updated: dispatches to push/pull handlers)
├── proto.rs             (new: all serde structs for wire types)
└── rpc/
    ├── mod.rs           (new)
    ├── push.rs          (new: stub push handler)
    └── pull.rs          (new: stub pull handler)
server/tests/
└── fixtures/
    ├── push_request.json       (captured in Phase 1)
    ├── pull_request_fresh.json
    └── pull_request_cursor.json
```

---

## Steps

### Step 2.1 — Wire-Format Serde Structs (`proto.rs`)

**Goal:** Define Rust structs that exactly model every message type exchanged over the WebSocket, verified against real captured frames.

**Implementation:**

Create `server/src/proto.rs` with the following types (all `#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]`):

```
RpcEnvelope          — top-level discriminated union on "_tag"
  Request { id, tag, payload: serde_json::Value }
  Interrupt { requestId }
  Ping

LiveStoreEvent       — { name, args: Value, seqNum: u64, parentSeqNum: u64, clientId, sessionId }

EffectOption<T>      — { "_tag": "Some", value: T } | { "_tag": "None" }
  (models Effect's Option encoding)

BackendId            — newtype around String

PushPayload          — { storeId, payload: Option<Value>, batch: Vec<LiveStoreEvent>, backendId: EffectOption<BackendId> }

PullCursor           — { backendId: BackendId, eventSequenceNumber: u64 }

PullPayload          — { storeId, payload: Option<Value>, cursor: EffectOption<PullCursor>, live: bool }

PullResponseBatchItem — { eventEncoded: LiveStoreEvent, metadata: EffectOption<SyncMetadata> }

SyncMetadata         — { "_tag": "SyncMessage.SyncMetadata", createdAt: String }

PageInfo             — { "_tag": "NoMore" } | { "_tag": "MoreUnknown" } | { "_tag": "MoreKnown", remaining: u64 }

PullResponsePayload  — { batch: Vec<PullResponseBatchItem>, pageInfo: PageInfo, backendId: BackendId }

PushAck              — {} (empty struct)

RpcSuccess<T>        — { "_tag": "Success", value: T }
RpcFailure           — { "_tag": "Failure", error: RpcError }
RpcError             — { "_tag": String, message: Option<String> }
RpcResponseValue<T>  — RpcSuccess<T> | RpcFailure

ServerEnvelope       — top-level discriminated union:
  Response { id, value: serde_json::Value }
  Chunk { id, value: serde_json::Value }
  End { id }
  Pong
```

All enums use `#[serde(tag = "_tag")]` internally consistent with Effect's encoding.

**Acceptance Criteria:**
- `cargo test` passes all serde round-trip tests (Step 2.1 tests below).
- Every struct field name matches the JSON key exactly (snake_case ↔ camelCase via `#[serde(rename_all = "camelCase")]` where needed).
- The three fixture files from Phase 1 can be deserialised without errors.

**Tests:**

*Unit tests in `proto.rs` (in a `#[cfg(test)] mod tests` block):*
```
test_push_request_roundtrip
  Deserialise push_request.json fixture → PushPayload.
  Re-serialise → JSON string.
  Deserialise again → compare to original.
  Assert: both values are equal.

test_pull_request_fresh_roundtrip
  Same for pull_request_fresh.json → PullPayload with cursor = None.

test_pull_request_cursor_roundtrip
  Same for pull_request_cursor.json → PullPayload with cursor = Some(...).

test_live_store_event_fields
  Deserialise a minimal event JSON.
  Assert: all six fields (name, args, seqNum, parentSeqNum, clientId, sessionId) present.

test_effect_option_none_deserialise
  Deserialise `{"_tag":"None"}` → EffectOption::None.

test_effect_option_some_deserialise
  Deserialise `{"_tag":"Some","value":42}` → EffectOption::Some(42).

test_page_info_no_more
  Deserialise `{"_tag":"NoMore"}` → PageInfo::NoMore.

test_page_info_more_known
  Deserialise `{"_tag":"MoreKnown","remaining":3}` → PageInfo::MoreKnown { remaining: 3 }.

test_push_ack_serialise
  Serialise PushAck → `{}`.

test_rpc_success_serialise
  Serialise RpcSuccess { value: PushAck } → `{"_tag":"Success","value":{}}`.

test_rpc_failure_serialise
  Serialise RpcFailure with tag "InvalidPushError" and message "OCC conflict"
  → `{"_tag":"Failure","error":{"_tag":"InvalidPushError","message":"OCC conflict"}}`.
```

**Coverage target:** 100% of `proto.rs`.

---

### Step 2.2 — Ping / Pong Keepalive

**Goal:** The server responds to Effect-RPC `{"_tag":"Ping"}` messages with `{"_tag":"Pong"}`, which is required for `RpcClient.SocketPinger` to mark the connection as live (`isConnected = true`).

**Note:** This is distinct from the WebSocket protocol-level Ping/Pong (handled in Phase 1, Step 1.4). This is an application-level JSON Ping/Pong on top of the WS connection.

**Implementation:**
- In `ws_handler.rs`, after parsing each incoming text frame as `RpcEnvelope`:
  - If `_tag == "Ping"`, immediately send `{"_tag":"Pong"}` as a text WS frame.
- No `id` field is needed in the Pong (Effect RPC pong is stateless).

**Acceptance Criteria:**
- A LiveStore client connecting to `ws://localhost:3000?storeId=test&transport=ws` has its `isConnected` SubscriptionRef become `true` within 15 seconds (the default ping interval).
- Server logs include `rpc_ping_received` and `rpc_pong_sent` log entries.

**Tests:**

*Integration test (`server/tests/ws_protocol.rs`):*
```
test_ping_pong_exchange
  Start axum server on random port.
  Connect WebSocket client.
  Send JSON text frame: {"_tag":"Ping"}.
  Assert: next received frame is {"_tag":"Pong"}.
  Assert: no other frames arrive within 100ms.
```

**Coverage target:** Ping/Pong path in `ws_handler.rs` is 100% covered.

---

### Step 2.3 — Stub Push Handler

**Goal:** The server parses a Push request and returns a `PushAck` response, allowing the LiveStore client to commit mutations successfully even though nothing is persisted yet.

**Implementation:**
- Create `server/src/rpc/push.rs` with `pub fn handle_push(id: &str, payload: PushPayload) -> String`.
- The function:
  1. Logs `push_received storeId={} batch_len={}`.
  2. Returns a serialised `Response { id, value: RpcSuccess { value: PushAck } }` JSON string.
- In `ws_handler.rs`, detect `tag == "SyncWsRpc.Push"`, deserialise payload as `PushPayload`, call `handle_push`, send result as text frame.

**Acceptance Criteria:**
- LiveStore client can successfully commit a mutation. The devtools panel shows events in the local event log.
- Server logs show `push_received` with the correct `storeId` and `batch_len`.
- The response frame is valid JSON matching the expected RPC Success shape.

**Tests:**

*Unit tests in `rpc/push.rs`:*
```
test_handle_push_returns_success_ack
  Construct a PushPayload with storeId="s1", batch of 1 event, backendId=None.
  Call handle_push("req-1", payload).
  Deserialise result as ServerEnvelope::Response.
  Assert: id == "req-1".
  Assert: value._tag == "Success".
  Assert: value.value == PushAck (empty object {}).

test_handle_push_empty_batch
  PushPayload with empty batch.
  Call handle_push.
  Assert: returns success ack (stub accepts everything).

test_handle_push_multi_event_batch
  PushPayload with 3 events.
  Call handle_push.
  Assert: returns success ack.
```

*Integration test (`server/tests/ws_protocol.rs` — continued):*
```
test_push_stub_integration
  Connect WebSocket.
  Send a valid Push Request frame (use push_request.json fixture, wrap in RpcEnvelope).
  Assert: receive a Response frame with _tag=="Success" and empty value.
```

**Coverage target:** 100% of `rpc/push.rs`.

---

### Step 2.4 — Stub Pull Handler

**Goal:** The server parses a Pull request and returns an empty `PullResponse` stream (one Chunk with empty batch, then End), allowing the LiveStore client to complete its initial bootstrap pull.

**Implementation:**
- Create `server/src/rpc/pull.rs` with `pub fn handle_pull_stub(id: &str, payload: PullPayload) -> Vec<String>`.
- The function returns a `Vec` of two serialised frames:
  1. `Chunk { id, value: PullResponsePayload { batch: [], pageInfo: NoMore, backendId: "<static-uuid>" } }`
  2. `End { id }`
- In `ws_handler.rs`, detect `tag == "SyncWsRpc.Pull"`, call `handle_pull_stub`, send both frames sequentially.
- Log `pull_received storeId={} live={} cursor={}`.

**Acceptance Criteria:**
- LiveStore client opens a store without errors. The devtools panel shows "synced" state.
- Server sends exactly two frames per Pull request: one `Chunk` and one `End`.
- The `Chunk` frame contains `pageInfo._tag == "NoMore"` and an empty `batch`.

**Tests:**

*Unit tests in `rpc/pull.rs`:*
```
test_handle_pull_stub_returns_chunk_then_end
  Call handle_pull_stub("req-2", pull_payload_fresh).
  Assert: returns Vec with exactly 2 elements.
  Deserialise [0] as ServerEnvelope::Chunk.
  Assert: chunk.id == "req-2".
  Assert: chunk.value.batch == [].
  Assert: chunk.value.pageInfo._tag == "NoMore".
  Deserialise [1] as ServerEnvelope::End.
  Assert: end.id == "req-2".

test_handle_pull_stub_with_cursor
  Call with a cursor-bearing PullPayload.
  Assert: same two-frame response (stub ignores cursor).

test_handle_pull_stub_live_flag
  Call with live=true.
  Assert: same two-frame response (stub ignores live flag).
```

*Integration test:*
```
test_pull_stub_integration
  Connect WebSocket.
  Send Pull Request frame with cursor=None, live=false.
  Assert: receive Chunk frame with empty batch and NoMore pageInfo.
  Assert: receive End frame.
  Assert: no more frames arrive within 200ms.
```

**Coverage target:** 100% of `rpc/pull.rs`.

---

### Step 2.5 — Interrupt Handling

**Goal:** The server handles `{"_tag":"Interrupt","requestId":"..."}` frames gracefully (used by the client to cancel an in-flight streaming Pull). In this stub phase, there is nothing to cancel, but the frame must not crash the server.

**Implementation:**
- In the WS dispatch loop, match `_tag == "Interrupt"` and log `rpc_interrupt_received requestId={}`. No response is sent (Effect RPC does not expect one for Interrupt).

**Acceptance Criteria:**
- Sending an Interrupt frame does not close the connection or produce an error log.
- Server logs show `rpc_interrupt_received`.

**Tests:**
```
test_interrupt_does_not_crash
  Connect WebSocket.
  Send {"_tag":"Interrupt","requestId":"req-999"}.
  Assert: connection remains open (no close frame received within 200ms).
  Assert: no subsequent frames received.
```

---

### Step 2.6 — Unknown Message Handling

**Goal:** Unknown or malformed messages are logged as warnings and discarded rather than crashing the server or closing the connection.

**Implementation:**
- In the dispatch loop, if `_tag` is unrecognised or JSON fails to parse, log `ws_unknown_message storeId={} error={}` at `WARN` level and continue the loop.

**Acceptance Criteria:**
- Sending `{"_tag":"Unknown"}` does not close the connection.
- Sending `not-json-at-all` does not close the connection.
- Both produce a `WARN` log entry.

**Tests:**
```
test_unknown_tag_does_not_close_connection
  Send {"_tag":"UnknownTag"}.
  Assert: connection remains open.

test_malformed_json_does_not_close_connection
  Send raw text "this is not json".
  Assert: connection remains open.
```

---

## End-to-End Smoke Test (Manual)

Use the `todomvc-sync-cf` example from the LiveStore repository:

1. Check out the LiveStore repo.
2. In `todomvc-sync-cf/src/livestore/livestore.worker.ts`, change `makeCfSync({ url: '...' })` to `makeCfSync({ url: 'ws://localhost:3000' })`.
3. Start the stack: `docker compose up`.
4. Open the app in a browser.
5. Verify: the app loads without console errors, the LiveStore devtools panel shows "synced".
6. Add a todo item.
7. Verify: the client emits a Push request (visible in server logs as `push_received`), and the mutation is committed locally.

---

## Coverage & Quality Requirements

| Requirement | Target |
|---|---|
| Line coverage (`cargo-llvm-cov`) | 100% of `proto.rs`, `rpc/push.rs`, `rpc/pull.rs`, updated portions of `ws_handler.rs` |
| Clippy warnings | Zero |
| `cargo fmt` | No diff |
| Test command | `cargo test` passes (all unit + integration) |
| Fixture files | 3 real captured frames in `server/tests/fixtures/` |

---

## Definition of Done

- [ ] `cargo test` passes with zero failures, including all serde round-trips against real fixture files.
- [ ] `cargo llvm-cov` reports 100% line coverage on all new/modified source files.
- [ ] `cargo clippy -- -D warnings` passes.
- [ ] A real LiveStore app connects, completes the initial pull without errors, and can commit mutations (which are logged but not persisted).
- [ ] Server handles Ping, Interrupt, and malformed messages without crashing or closing the connection.
- [ ] All three Phase 1 fixture JSON files are deserialised correctly in tests.
