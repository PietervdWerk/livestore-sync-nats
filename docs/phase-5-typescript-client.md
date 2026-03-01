# Phase 5 — TypeScript Client Package

## Goal

Publish a minimal, well-typed TypeScript npm package (`livestore-sync-nats`) that acts as a drop-in replacement for `@livestore/sync-cf` in a LiveStore application. The package exports a single function `makeNatsSync` that configures the underlying `makeWsSync` transport from `@livestore/sync-cf` to point at the Rust server and inject the JWT into the `payload` parameter. No WebSocket logic is duplicated — the package is a thin configuration adapter.

---

## Background: Why a Thin Wrapper

`@livestore/sync-cf` already ships a battle-tested WebSocket transport (`makeWsSync`) that handles:
- Effect-RPC framing
- Reconnect backoff (1 second retry, `Schedule.fixed(1000)`)
- Ping/pong keepalive (10 s interval)
- Chunk-size limiting (`MAX_WS_MESSAGE_BYTES`, `MAX_PUSH_EVENTS_PER_REQUEST`)
- `isConnected` tracking

Reproducing this would be ~400 lines of Effect TypeScript requiring tight version coupling to LiveStore internals. Instead, `makeNatsSync` is ~30 lines:

```typescript
import { makeWsSync } from '@livestore/sync-cf/client'
import type { SyncBackend } from '@livestore/common'

export interface MakeNatsSyncOptions {
  /** WebSocket URL of the Rust sync server */
  url: string
  /**
   * JWT to include as payload.authToken.
   * Can be a static string or a function called at connection time
   * (useful for refreshable tokens).
   */
  authToken?: string | (() => string)
}

export const makeNatsSync = (
  options: MakeNatsSyncOptions,
): SyncBackend.SyncBackendConstructor => {
  return makeWsSync({
    url: options.url,
    // The payload is passed as a query param and decoded by the Rust server
  })
  // makeWsSync uses the `payload` from MakeBackendArgs, which comes from the adapter.
  // We override it at the adapter level — see usage section below.
}
```

Wait — the `payload` is passed by the LiveStore adapter from the app's `sync.backend` call, not by `makeWsSync` itself. The correct pattern is to wrap the `SyncBackendConstructor` to inject `payload` before delegating:

```typescript
export const makeNatsSync = (
  options: MakeNatsSyncOptions,
): SyncBackend.SyncBackendConstructor => {
  const inner = makeWsSync({ url: options.url })
  return (args) => {
    const token = typeof options.authToken === 'function'
      ? options.authToken()
      : options.authToken
    return inner({
      ...args,
      payload: token != null ? { authToken: token } : args.payload,
    })
  }
}
```

This is the complete implementation. The wrapper intercepts `MakeBackendArgs`, injects the token into `payload`, and delegates to `makeWsSync` for all transport concerns.

---

## Repository Layout (after this phase)

```
packages/
└── client/
    ├── package.json
    ├── tsconfig.json
    ├── tsconfig.build.json
    ├── src/
    │   └── index.ts          # makeNatsSync export
    └── tests/
        ├── unit/
        │   └── make-nats-sync.test.ts
        └── integration/
            └── full-stack.test.ts
```

---

## Steps

### Step 5.1 — Package Scaffold

**Goal:** A valid npm package that compiles cleanly and has the correct metadata.

**Implementation:**

`packages/client/package.json`:
```json
{
  "name": "livestore-sync-nats",
  "version": "0.1.0",
  "description": "LiveStore sync adapter for self-hosted NATS JetStream backends",
  "type": "module",
  "main": "./dist/index.js",
  "types": "./dist/index.d.ts",
  "exports": {
    ".": {
      "import": "./dist/index.js",
      "types": "./dist/index.d.ts"
    }
  },
  "scripts": {
    "build": "bun build --target browser src/index.ts --outdir dist --declaration",
    "test": "bun test",
    "typecheck": "tsc --noEmit"
  },
  "peerDependencies": {
    "@livestore/common": ">=0.3.0",
    "@livestore/sync-cf": ">=0.3.0"
  },
  "devDependencies": {
    "@livestore/common": "^0.3.1",
    "@livestore/sync-cf": "^0.3.1",
    "typescript": "^5.0.0",
    "bun-types": "latest"
  }
}
```

`packages/client/tsconfig.json`:
```json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "ESNext",
    "moduleResolution": "bundler",
    "strict": true,
    "exactOptionalPropertyTypes": true,
    "noUncheckedIndexedAccess": true,
    "declaration": true,
    "declarationMap": true,
    "outDir": "./dist",
    "rootDir": "./src"
  },
  "include": ["src"]
}
```

**Acceptance Criteria:**
- `bun install` in `packages/client/` resolves all deps without errors.
- `bun run typecheck` passes with zero errors.
- `bun run build` produces `dist/index.js` and `dist/index.d.ts`.

**Tests:**
```
test_package_exports_make_nats_sync
  Import makeNatsSync from the built package.
  Assert: typeof makeNatsSync === 'function'.
  (This is a build-time type check + runtime import test.)
```

---

### Step 5.2 — `makeNatsSync` Implementation

**Goal:** Implement and export `makeNatsSync` with full TypeScript types, token injection, and no duplicated transport logic.

**Implementation:**

`packages/client/src/index.ts` (complete file):
```typescript
import { makeWsSync } from '@livestore/sync-cf/client'
import type { SyncBackend } from '@livestore/common'

/**
 * Options for makeNatsSync.
 */
export interface MakeNatsSyncOptions {
  /**
   * WebSocket URL of the Rust NATS sync server.
   * Accepts ws://, wss://, http://, or https:// schemes.
   *
   * @example 'ws://localhost:3000'
   * @example 'wss://sync.myapp.com'
   */
  url: string

  /**
   * JWT to include as `payload.authToken` on every connection.
   *
   * - Pass a string for a static token (e.g. during dev).
   * - Pass a function for a refreshable token; it is called once
   *   at connection time (not on every message).
   *
   * If omitted, no authToken is injected (useful if you pass
   * payload directly via the LiveStore adapter config instead).
   */
  authToken?: string | (() => string)
}

/**
 * Creates a LiveStore SyncBackend that connects to a self-hosted
 * NATS JetStream sync server.
 *
 * Drop-in replacement for `makeWsSync` from `@livestore/sync-cf`.
 *
 * @example
 * ```ts
 * import { makeNatsSync } from 'livestore-sync-nats'
 * import { makeWorker } from '@livestore/adapter-web/worker'
 * import { schema } from './schema.ts'
 *
 * makeWorker({
 *   schema,
 *   sync: {
 *     backend: makeNatsSync({
 *       url: 'wss://sync.myapp.com',
 *       authToken: () => myAuthStore.getAccessToken(),
 *     }),
 *   },
 * })
 * ```
 */
export const makeNatsSync = (
  options: MakeNatsSyncOptions,
): SyncBackend.SyncBackendConstructor => {
  const innerConstructor = makeWsSync({ url: options.url })

  return (args) => {
    const token =
      typeof options.authToken === 'function'
        ? options.authToken()
        : options.authToken

    const enrichedArgs =
      token != null
        ? { ...args, payload: { ...(args.payload as Record<string, unknown> ?? {}), authToken: token } }
        : args

    return innerConstructor(enrichedArgs)
  }
}
```

**Acceptance Criteria:**
- `makeNatsSync({ url: 'ws://localhost:3000' })` returns a function matching `SyncBackendConstructor`.
- When `authToken` is a string, the injected `payload.authToken` equals that string.
- When `authToken` is a function, it is called once per connection and the result is injected.
- When `authToken` is omitted, `args.payload` is passed through unchanged.
- TypeScript strict mode raises no errors on the implementation.
- The return type exactly matches `SyncBackend.SyncBackendConstructor` (no `any` assertions on the public API).

**Tests (`packages/client/tests/unit/make-nats-sync.test.ts`):**

All unit tests mock `makeWsSync` from `@livestore/sync-cf/client` using Bun's built-in mock API so no real network is needed.

```typescript
// Mock makeWsSync to capture what args it receives
import { mock } from 'bun:test'

const capturedArgs: MakeBackendArgs[] = []
const mockInnerConstructor = mock((args: MakeBackendArgs) => {
  capturedArgs.push(args)
  return Effect.succeed(mockSyncBackend)
})
mock.module('@livestore/sync-cf/client', () => ({
  makeWsSync: () => mockInnerConstructor,
}))
```

```
test_make_nats_sync_returns_constructor
  const backend = makeNatsSync({ url: 'ws://localhost:3000' })
  Assert: typeof backend === 'function'

test_static_auth_token_injected
  makeNatsSync({ url: '...', authToken: 'my-token' })
  Call the returned constructor with args = { storeId: 's', clientId: 'c', payload: undefined }
  Assert: mockInnerConstructor called with payload.authToken === 'my-token'

test_function_auth_token_called_per_connection
  let callCount = 0
  const tokenFn = () => { callCount++; return 'token-' + callCount }
  const ctor = makeNatsSync({ url: '...', authToken: tokenFn })
  Call ctor twice (two connections).
  Assert: callCount === 2
  Assert: first call payload.authToken === 'token-1'
  Assert: second call payload.authToken === 'token-2'

test_no_auth_token_passes_original_payload
  const ctor = makeNatsSync({ url: '...' })
  Call with args = { storeId: 's', clientId: 'c', payload: { userId: '123' } }
  Assert: mockInnerConstructor called with payload === { userId: '123' } (unchanged)

test_auth_token_merges_with_existing_payload
  const ctor = makeNatsSync({ url: '...', authToken: 'tok' })
  Call with args = { payload: { userId: '123' } }
  Assert: mockInnerConstructor called with payload === { userId: '123', authToken: 'tok' }

test_auth_token_does_not_overwrite_unrelated_payload_fields
  Existing payload has { tenantId: 'abc' }.
  makeNatsSync with authToken: 'x'.
  Assert: resulting payload has both tenantId: 'abc' and authToken: 'x'.

test_url_passed_to_make_ws_sync
  let capturedUrl: string | undefined
  mock makeWsSync to capture url option.
  makeNatsSync({ url: 'wss://my-server.com' })
  Assert: makeWsSync called with { url: 'wss://my-server.com' }
```

**Coverage target:** 100% of `src/index.ts` branches.

---

### Step 5.3 — Integration Test Against the Full Stack

**Goal:** Prove `makeNatsSync` works end-to-end with the running Rust server + NATS, simulating the real LiveStore engine call pattern.

**Note:** This test does not run the LiveStore engine (which requires a browser/WASM environment). Instead, it calls the `SyncBackendConstructor` directly and drives the returned `SyncBackend` object, exercising the real WebSocket transport against the real server.

**Implementation:**

`packages/client/tests/integration/full-stack.test.ts`:
```typescript
import { Effect, Option, Stream, Layer, ... } from '@livestore/utils/effect'
import { makeNatsSync } from '../../src/index.ts'

// Pre-generated dev JWT (signed with "dev-secret-change-me", exp far future)
const DEV_JWT = process.env.DEV_JWT ?? '<pre-generated-dev-jwt>'
const SERVER_URL = process.env.SYNC_SERVER_URL ?? 'ws://localhost:3000'
```

```
test_connect_and_ping  (requires running server)
  const ctor = makeNatsSync({ url: SERVER_URL, authToken: DEV_JWT })
  const backend = await Effect.runPromise(
    ctor({ storeId: 'integration-test', clientId: 'client-1', payload: undefined })
      .pipe(Effect.provide(testLayer))
  )
  await Effect.runPromise(backend.connect)
  const isConnected = await SubscriptionRef.get(backend.isConnected)
  Assert: isConnected === true

test_push_and_pull_roundtrip  (requires running server)
  const event = { name: 'created-v1', args: { id: 'x' }, seqNum: 1, parentSeqNum: 0,
                  clientId: 'c1', sessionId: 's1' }
  Push the event via backend.push([event]).
  Pull from cursor = None.
  Assert: received batch contains the event with matching name and args.

test_auth_failure_does_not_connect  (requires running server)
  makeNatsSync({ url: SERVER_URL, authToken: 'invalid.jwt.token' })
  Call ctor and await backend.connect.
  Assert: Effect fails with IsOfflineError or UnknownError.
```

These tests are **integration tests** that require `docker compose up` and are tagged `#[cfg(feature = "integration")]` (Bun equivalent: skip if `INTEGRATION=true` env var is not set).

---

### Step 5.4 — Build & Publish Verification

**Goal:** The built package is importable from a plain TypeScript file with no bundler configuration needed.

**Tests:**
```
test_esm_import
  Write a temp TS file that does: import { makeNatsSync } from './dist/index.js'
  Run it with bun.
  Assert: no import errors, makeNatsSync is a function.

test_type_declarations_present
  Assert: dist/index.d.ts exists and contains 'makeNatsSync'.
  Assert: dist/index.d.ts contains 'MakeNatsSyncOptions'.
```

---

## Load Tests (Client Package)

These tests run in a Node.js/Bun environment and require the full stack running:

```
test_100_simultaneous_connections
  Spawn 100 async tasks each creating a SyncBackend via makeNatsSync.
  All connect to the same SERVER_URL with different storeIds.
  Assert: all 100 backends reach isConnected=true within 10 seconds.

test_reconnect_after_server_restart  (manual verification)
  Connect one client.
  Restart the Rust server (kill + restart).
  Assert: client reconnects automatically (via makeWsSync's built-in retry schedule).
  Assert: isConnected transitions false → true after reconnect.
  Time the reconnect: should be <= 2 seconds.
```

---

## Coverage & Quality Requirements

| Requirement | Target |
|---|---|
| Statement/branch coverage (Bun `--coverage`) | 100% of `src/index.ts` |
| TypeScript strict mode | No errors |
| `bun run typecheck` | Passes |
| `bun run build` | Produces `dist/index.js` and `dist/index.d.ts` |
| Peer dep versions | Tested against `@livestore/sync-cf` 0.3.x and 0.4.x (if available) |

---

## Definition of Done

- [ ] `bun test` passes all unit tests (no running server required).
- [ ] `bun run build` produces clean ESM output with type declarations.
- [ ] `bun run typecheck` passes with zero errors.
- [ ] Integration test `test_push_and_pull_roundtrip` passes against `docker compose up` stack.
- [ ] Auth failure integration test confirms the client does not silently ignore a 401.
- [ ] A real LiveStore `todomvc` example app (from the LiveStore repo) runs with its sync backend changed to `makeNatsSync({ url: 'ws://localhost:3000', authToken: devJwt })` and syncs correctly between two browser tabs.
- [ ] 100% branch coverage on `src/index.ts`.
