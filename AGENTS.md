# Agent Guidelines — livestore-sync-nats

This file is the authoritative reference for any automated agent (AI or CI) working on this repository. Read it in full before making any changes.

---

## Project Structure

```
livestore-sync-nats/
├── server/          — Rust binary (axum + NATS JetStream)
├── packages/client/ — TypeScript npm package (makeNatsSync)
├── docs/            — Phase-by-phase implementation specs
├── devbox.json      — Pinned dev environment (all tools)
├── Taskfile.yml     — Root task runner (delegates to sub-projects)
├── server/Taskfile.yml
└── packages/client/Taskfile.yml
```

---

## Dev Environment

All tools are managed by **devbox**. Before running any commands, ensure the devbox shell is active:

```sh
devbox shell
```

This provides: `rustup` (stable Rust), `cargo-nextest`, `cargo-llvm-cov`, `cargo-criterion`, `cargo-watch`, `bun`, `docker`, `docker-compose`, `websocat`, `jwt-cli`, and `go-task`.

---

## Package Version Policy

**Always use the latest stable version of every dependency.**

- When adding a new Rust crate to `Cargo.toml`, fetch the current latest version from crates.io and pin it exactly (e.g. `tokio = "1.45.1"`). Do not use `*`, bare `"1"`, or outdated versions.
- When adding a new npm package to `package.json`, fetch the current latest version from npmjs.com and pin it exactly (e.g. `"typescript": "5.8.3"`). Do not use `latest` as a version string.
- When updating `devbox.json`, always pick the highest version listed by `devbox search <package>` — never leave a package on an older version unless there is a documented compatibility blocker noted in a comment.
- Before starting any phase, check whether pinned dependency versions are still current. Update any that have fallen behind before writing new code.

---

## Task Reference

Use `task --list` at the repo root to see all tasks. The most important ones are listed below.

### First-time setup

```sh
task setup          # Install Rust toolchain components + bun deps
```

### Daily workflow

| Goal | Command |
|---|---|
| Build everything | `task build` |
| Run all tests | `task test` |
| Run unit tests only (fast, no Docker) | `task test:unit` |
| Run integration tests (needs Docker) | `task test:integration` |
| Lint everything | `task lint` |
| Format everything | `task fmt` |
| Check formatting (no writes) | `task fmt:check` |
| Generate coverage report | `task coverage` |
| Full CI pipeline locally | `task ci` |
| Fast CI (no integration tests) | `task ci:fast` |

### Docker Compose

| Goal | Command |
|---|---|
| Start full stack (NATS + server) | `task up` |
| Stop stack | `task down` |
| Tail all logs | `task logs` |
| Tail server logs only | `task logs:server` |
| Check server health | `task health` |
| Check NATS JetStream status | `task nats:status` |
| List NATS streams | `task nats:streams` |

### Rust server (run from repo root or inside `server/`)

| Goal | Command |
|---|---|
| Build (debug) | `task server:build` |
| Build (release) | `task server:build:release` |
| Fast type-check | `task server:build:check` |
| Watch + recheck on save | `task server:watch` |
| Run all Rust tests | `task server:test` |
| Run unit tests only | `task server:test:unit` |
| Run integration tests | `task server:test:integration` |
| Run load tests | `task server:test:load` |
| Run a single test | `task server:test:single NAME=test_health_returns_200` |
| Lint (clippy -D warnings) | `task server:lint` |
| Auto-fix clippy lints | `task server:lint:fix` |
| Format | `task server:fmt` |
| Check format | `task server:fmt:check` |
| Coverage (HTML, opens browser) | `task server:coverage` |
| Coverage (lcov, CI mode) | `task server:coverage:ci` |
| Fail if coverage < 100% | `task server:coverage:check` |
| Run benchmarks | `task server:bench` |

### TypeScript client (run from repo root or inside `packages/client/`)

| Goal | Command |
|---|---|
| Install dependencies | `task client:install` |
| Build (ESM + types) | `task client:build` |
| Type-check | `task client:lint` |
| Run all tests | `task client:test` |
| Run unit tests only | `task client:test:unit` |
| Run integration tests | `task client:test:integration` |
| Coverage | `task client:coverage` |

### Utilities

```sh
task jwt:dev                     # Generate a dev JWT (signed with dev-secret-change-me, 1h TTL)
task ws:connect STORE=my-store JWT=<token>   # Open a raw WebSocket to the server
```

---

## When to Run Which Tasks

### Before committing any change

```sh
task ci:fast     # fmt:check + lint + unit tests
```

### Before opening a pull request

```sh
task ci          # fmt:check + lint + all tests + coverage
```

Coverage must reach **100% line coverage** on every file touched in the PR. The exact coverage targets per phase are documented in `docs/overview.md`.

### After changing `Cargo.toml` or `package.json`

```sh
task build       # Ensure everything still compiles
task test:unit   # Ensure no regressions
```

### After changing Docker Compose or the Dockerfile

```sh
task up          # Full rebuild and start
task health      # Confirm server is healthy
task nats:status # Confirm JetStream is active
task down        # Clean up
```

### When implementing a new phase

1. Read the corresponding `docs/phase-N-*.md` in full before writing any code.
2. Implement the step, then immediately run `task server:test:unit` (or `task client:test:unit`).
3. Only move to the next step once unit tests pass and coverage is 100% on the new file.
4. Run `task server:test:integration` after completing each full phase.
5. Run `task ci` before marking the phase done.

---

## Rust Code Quality Rules

- **Zero clippy warnings**: `task server:lint` must pass with `-D warnings`. Fix all warnings before committing — never `#[allow(...)]` unless there is a documented reason in a comment.
- **Formatted code**: `task server:fmt:check` must produce no diff. Run `task server:fmt` to fix.
- **100% line coverage**: Every non-entrypoint source line must be exercised. The `#[tokio::main]` entrypoint is exempt. Use `task server:coverage:check` to enforce this in CI.
- **No panics in production paths**: Use `?` and `anyhow::Result` / typed errors throughout. Never `.unwrap()` outside of tests.

---

## TypeScript Code Quality Rules

- **Strict mode**: `tsconfig.json` must have `"strict": true`, `"exactOptionalPropertyTypes": true`, `"noUncheckedIndexedAccess": true`. These must not be weakened.
- **100% branch coverage**: Use `task client:coverage` to verify. Every branch in `src/index.ts` must be tested.
- **No `any`**: The public API surface must not use `any`. Internal use requires a comment explaining why it is unavoidable.
- **Type-check passes**: `task client:lint` (tsc `--noEmit`) must produce zero errors before every commit.

---

## Integration Test Requirements

Integration tests require Docker. The NATS container is started automatically by `testcontainers-rs` inside the Rust tests — you do not need to run `task up` first. However, Docker must be running on the host.

For the TypeScript client integration tests (`task client:test:integration`), the full stack must be running:

```sh
task up                         # Start NATS + Rust server
task client:test:integration    # Then run client integration tests
task down                       # Clean up afterwards
```

---

## Commit Hygiene

- Never commit with failing tests or lint errors.
- Never commit generated files (`dist/`, `target/`, `lcov.info`).
- All commit messages must follow **Conventional Commits**:

  ```
  <type>(scope): <short description>

  step: N.X
  ```

  Valid types: `feat`, `fix`, `test`, `refactor`, `chore`, `docs`.

  Examples:
  - `feat(server): add health endpoint` (footer: `step: 1.3`)
  - `test(server): add ping/pong round-trip test` (footer: `step: 2.1`)
  - `chore(server): update Cargo.toml dependencies` (footer: `step: 3.0`)
