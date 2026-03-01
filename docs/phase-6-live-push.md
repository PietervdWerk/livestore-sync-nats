# Phase 6 — Live Push (Server-to-Client Streaming)

## Goal

Complete the real-time sync loop. When a LiveStore client sends a Pull request with `live: true`, the server first serves the historical backlog (the catch-up batch) and then keeps the stream open, forwarding any new events published to NATS as they arrive. This is what makes mutations from browser tab A appear in browser tab B within milliseconds, without tab B polling.

---

## Background: How Live Pull Works End-to-End

```
Tab A                    Rust Server              NATS JetStream
  │                          │                         │
  │── Push(batch) ──────────>│                         │
  │                          │── publish events ──────>│
  │<─ PushAck ───────────────│                         │
  │                          │                    [seq 1..N stored]
  │                          │                         │
Tab B                        │                         │
  │── Pull(live=true) ──────>│                         │
  │                          │── fetch(0..N) ──────────>│
  │                          │<─ batch[1..N] ──────────│
  │<─ Chunk(batch[1..N]) ────│                         │
  │                          │── subscribe(from N+1) ──>│
  │                          │                    [waiting for new msgs]
  │                          │                         │
Tab A                        │                         │
  │── Push(new event) ──────>│                         │
  │                          │── publish(seq N+1) ─────>│
  │<─ PushAck ───────────────│                    [msg arrives on subscription]
  │                          │<─ msg(seq N+1) ──────────│
  │                          │                         │
Tab B                        │                         │
  │<─ Chunk(batch[N+1]) ─────│                         │
```

The critical detail is that the NATS subscription must start **at or before** the point where the historical fetch ends. If the historical fetch returns events up to sequence N, the subscription must start at N (not N+1) to avoid a race where an event at N+1 is published between the fetch and the subscription start. In practice this means: create the NATS subscription first, then fetch history, then stream the subscription output, deduplicating on `seqNum`.

---

## Repository Changes (after this phase)

```
server/src/
├── nats.rs              (updated: add live_subscribe function)
└── rpc/
    └── pull.rs          (updated: live pull path with NATS subscription forwarding)
server/tests/
└── live_push_integration.rs  (new: testcontainers-based real-time tests)
```

---

## Steps

### Step 6.1 — NATS Ordered Consumer Subscription (`live_subscribe`)

**Goal:** Create a long-lived NATS consumer that delivers new messages from a given sequence number and yields them as an async Rust stream.

**Implementation:**

In `nats.rs`, add function:
```rust
pub async fn live_subscribe(
    js: &jetstream::Context,
    store_id: &str,
    from_seq: u64,
) -> anyhow::Result<impl Stream<Item = anyhow::Result<LiveStoreEvent>>>
```

Implementation:
1. Ensure stream exists (`ensure_stream`).
2. Create an ordered, ephemeral push consumer on `events.<storeId>`:
   - `deliver_policy`: `ByStartSequence(from_seq)` (inclusive).
   - `ack_policy`: `None`.
   - `flow_control`: `true`.
   - `idle_heartbeat`: `5s` (server sends heartbeat if no messages — keeps consumer alive).
3. Subscribe to the consumer's deliver subject.
4. Return an `async_stream::stream!` that:
   - Yields each incoming NATS message deserialized as `LiveStoreEvent`.
   - On deserialization error, yields `Err(...)` and continues.
   - On consumer close or heartbeat timeout (> 30s with no message or heartbeat), yields a terminal error.

**Acceptance Criteria:**
- Calling `live_subscribe` on an empty store returns a stream that yields nothing until a message is published.
- Publishing a message to `events.<storeId>` causes the stream to yield that message within 100ms.
- Publishing 10 messages in quick succession causes the stream to yield all 10 in order.
- Dropping the stream handle (consumer out of scope) cleanly cancels the NATS subscription.
- A storeId that does not yet have a stream: `live_subscribe` implicitly creates it.

**Tests:**
```
test_live_subscribe_empty_then_publish
  Start NATS container.
  live_subscribe(js, "store", 1) → stream.
  Spawn task: sleep 50ms, then publish one event directly to NATS.
  Collect next item from stream (with 2s timeout).
  Assert: event received, name matches published event.

test_live_subscribe_yields_in_order
  live_subscribe(js, "store", 1).
  Publish events seqNum=1,2,3 in rapid succession.
  Collect 3 items.
  Assert: seqNums == [1, 2, 3].

test_live_subscribe_starts_from_seq
  Publish events 1..5 (already persisted).
  live_subscribe(js, "store", 3) → stream (from seq 3).
  Collect immediately available items.
  Assert: first item.seqNum == 3 (not 1).

test_live_subscribe_drop_cancels_subscription
  live_subscribe → stream handle.
  Drop handle.
  Assert: no NATS consumer leak (verify via NATS monitoring API: consumer count == 0 after drop).
```

---

### Step 6.2 — Pull Handler: Live Mode

**Goal:** When `live: true` in the Pull request, serve history then keep the WS stream open and forward NATS subscription events as they arrive.

**Implementation:**

Update `rpc/pull.rs` — the `handle_pull` function:

```
if payload.live == false:
    [existing behaviour: fetch + Chunk + End]

if payload.live == true:
    1. Determine from_seq = cursor.eventSequenceNumber (or 0 for None cursor).
    2. Create live_subscribe(js, store_id, from_seq + 1) — subscription for future events.
    3. Fetch historical events via fetch_events(js, store_id, from_seq, 100).
    4. Send Chunk with historical batch (with appropriate pageInfo).
    5. If historical batch was full (has_more=true):
       - Send End is NOT sent yet.
       - Continue fetching pages and sending Chunks until NoMore.
    6. Enter live loop:
       for each event from the NATS subscription stream:
         Send Chunk with batch=[event], pageInfo=MoreUnknown.
         (No End is sent — the stream stays open.)
    7. On WS close (detected via channel cancellation):
       - Drop the NATS subscription stream.
       - Exit the loop.
    8. On Interrupt RPC message for this request's ID:
       - Drop the NATS subscription stream.
       - Send End frame.
       - Exit the loop.
```

**Race condition avoidance:**
- Start the NATS subscription (step 2) BEFORE fetching history (step 3).
- After streaming history, deduplicate any events from the subscription that overlap with the history batch (compare by `seqNum`): skip subscription events with `seqNum <= last_history_seqNum`.

**Acceptance Criteria:**
- `live=false` Pull behaviour is unchanged (regression test from Phase 3).
- `live=true` Pull with an empty store: sends empty Chunk immediately, then stays open.
- After sending the initial batch, new events appear in the WS stream within 200ms of being pushed.
- Closing the WS connection drops the NATS subscription with no error logs.
- Sending an Interrupt RPC for the pull request ID terminates the stream with an End frame.
- Deduplication: no event is delivered twice even in the race window between history fetch and subscription start.

**Tests:**
```
test_live_pull_empty_store_stays_open
  Connect WS. Send Pull with live=true, cursor=None.
  Assert: receive Chunk(empty) immediately.
  Wait 500ms.
  Assert: no End frame received (stream stays open).

test_live_pull_delivers_new_events
  Connect WS. Send Pull with live=true.
  (After initial empty Chunk) Push one event via a separate WS connection.
  Assert: live pull stream delivers a Chunk containing that event within 200ms.

test_live_pull_historical_then_live
  Pre-push 3 events (seqNum 1,2,3).
  Connect WS. Send Pull with live=true, cursor=None.
  Assert: initial Chunk has events 1,2,3.
  Push event seqNum=4.
  Assert: second Chunk has event 4.

test_live_pull_no_duplicate_on_race
  Arrange: subscription starts, then between subscription start and history fetch,
  one more event is published (seqNum=N).
  History fetch returns events up to N.
  Assert: event N appears in the history Chunk, NOT in the live subscription stream
  (deduplication works).

test_live_pull_ws_close_cancels_subscription
  Open live pull. Verify NATS consumer exists (monitoring API).
  Close WS.
  Wait 500ms.
  Assert: NATS consumer count for this storeId == 0.

test_live_pull_interrupt_sends_end
  Open live pull (WS stays open).
  Send Interrupt RPC with the pull request's ID.
  Assert: receive End frame with matching ID.
  Assert: NATS consumer cleaned up.

test_live_pull_multiple_clients_same_store
  3 clients simultaneously open live pull on same storeId.
  Push one event.
  Assert: all 3 clients receive the event within 200ms.
  Assert: each client has its own NATS consumer.
  Close all 3 WS connections.
  Assert: all 3 consumers cleaned up.

test_live_pull_regression_non_live_unchanged  (regression)
  Pull with live=false. Push 3 events. Pull again with live=false.
  Assert: second pull returns all 3 events and sends End.
```

---

### Step 6.3 — Interrupt Handling for Live Pulls

**Goal:** The Interrupt RPC message (which the client sends to cancel an in-flight streaming RPC) must cleanly terminate an active live pull subscription.

**Implementation:**
- In the WS dispatch loop, when an Interrupt message is received with `requestId` matching an active live pull:
  1. Signal the live pull loop to stop (via a `tokio::sync::oneshot` or `CancellationToken`).
  2. Wait for the pull task to finish.
  3. Send `End { id: requestId }`.
- Track active live pull tasks in a `HashMap<String, CancellationToken>` in the WS connection state.
- On WS close, cancel all active pull tasks.

**Acceptance Criteria:**
- Interrupt for a live pull ID terminates the subscription and sends End.
- Interrupt for an unknown request ID is ignored silently (with a debug log).
- WS close cancels all active live pulls without requiring explicit Interrupt.

**Tests:**
```
test_interrupt_unknown_request_id_ignored
  Open WS (no active pull).
  Send Interrupt for "non-existent-id".
  Assert: connection stays open, no error.

test_interrupt_after_pull_completes
  Do a non-live pull (completes with End).
  Send Interrupt for that same request ID.
  Assert: ignored silently, connection stays open.
```

---

### Step 6.4 — Backpressure & Slow Client Protection

**Goal:** A client whose WS receive buffer is full does not block event delivery to other clients or cause unbounded memory growth in the server.

**Implementation:**
- Use `tokio::sync::mpsc` channel (bounded, capacity 256) between the NATS subscription task and the WS sender task.
- If the channel is full (client is not reading), drop the message and log `slow_client_dropped storeId={} seqNum={}` at `WARN`.
- After 10 consecutive dropped messages, close the WS connection with code 1008 (Policy Violation) and log `slow_client_disconnected`.

**Acceptance Criteria:**
- A client that stops reading WS frames receives a close frame within a reasonable time (< 30 seconds) rather than causing the server to stall.
- Other clients connected to the same storeId are unaffected by one slow client.
- Server memory usage does not grow unboundedly while a slow client is connected.

**Tests:**
```
test_slow_client_disconnected
  Connect a WS client but never read any messages from it (simulate full buffer by not consuming).
  Push 300 events rapidly from another connection.
  Assert: slow client WS is closed with code 1008 within 30s.
  Assert: a second well-behaved client connected to the same store receives all 300 events.

test_other_clients_unaffected_by_slow_client
  Connect client_A (slow) and client_B (fast, reads normally).
  Push 50 events.
  Assert: client_B receives all 50 events without delays.
```

---

## End-to-End Two-Tab Real-Time Test (Manual)

1. `docker compose up --build`
2. Open `todomvc` LiveStore example with `makeNatsSync({ url: 'ws://localhost:3000', authToken: devJwt })`.
3. Open two browser tabs pointing to the same app.
4. In Tab A: add a todo item "Buy milk".
5. Observe Tab B: "Buy milk" appears within 500ms without any manual refresh.
6. In Tab B: check off the item.
7. Observe Tab A: item shown as completed.
8. Measure round-trip latency (browser console timestamps): should be < 100ms on localhost.

---

## Load Tests

```
test_10_clients_live_pull_one_pusher
  10 WebSocket clients, all connected with live=true pull on "shared-store".
  One additional client pushes 100 events at 10 events/second.
  Assert: all 10 live clients receive all 100 events.
  Assert: p99 delivery latency < 100ms per event.
  Assert: no NATS consumer leaks after test completes.

test_fanout_latency_under_load
  100 concurrent live-pull clients on the same storeId.
  Push 1 event.
  Assert: all 100 clients receive the event.
  Measure: time from push to last client receiving the event.
  Assert: p99 time < 500ms.

test_live_pull_connection_churn
  In a loop for 30 seconds:
    Open a live-pull WS connection, receive 5 events, close connection.
  Assert: no NATS consumer leaks accumulate over time.
  Assert: server memory is stable (no unbounded growth).
```

---

## Coverage & Quality Requirements

| Requirement | Target |
|---|---|
| Line coverage (`cargo-llvm-cov`) | 100% of `nats::live_subscribe`, live path in `rpc/pull.rs`, interrupt handling in `ws_handler.rs` |
| Clippy warnings | Zero |
| `cargo fmt` | No diff |
| Test command | `cargo test` passes (all unit + testcontainers integration) |
| Load test | All load tests in this phase pass |
| Memory | No unbounded growth under connection churn (verified via `valgrind` or `heaptrack` or server-side metric) |

---

## Definition of Done

- [ ] `cargo test` passes including all live-push integration tests.
- [ ] `cargo llvm-cov` reports 100% line coverage on all new/modified source files.
- [ ] Two-tab real-time manual test: mutation in Tab A appears in Tab B within 500ms.
- [ ] `test_10_clients_live_pull_one_pusher` passes with p99 latency < 100ms.
- [ ] `test_fanout_latency_under_load` (100 clients) passes with p99 < 500ms.
- [ ] WS close always cleans up the NATS consumer (no leaks under `test_live_pull_connection_churn`).
- [ ] Slow client is disconnected gracefully; fast clients are unaffected.
- [ ] Interrupt RPC terminates a live pull and sends End.
- [ ] No event delivered twice in the history/live transition race condition.
