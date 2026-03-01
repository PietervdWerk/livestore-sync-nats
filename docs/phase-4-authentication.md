# Phase 4 — JWT Authentication

## Goal

Reject unauthenticated or invalidly-authenticated WebSocket connections before any NATS I/O occurs. The LiveStore client passes authentication material in the `payload` query parameter (a URI-encoded JSON object). The Rust server decodes this, extracts `authToken`, validates it as a JWT signed with `HS256`, and only upgrades to WebSocket if validation succeeds. All secret material is loaded from environment variables.

---

## Background: How LiveStore Passes Auth

The LiveStore client encodes the `payload` option from `makeNatsSync` as a URI-encoded JSON string in the WebSocket URL:

```
ws://localhost:3000?storeId=my-store&transport=ws&payload=%7B%22authToken%22%3A%22eyJ...%22%7D
```

Decoded: `payload = {"authToken":"eyJ..."}`

The server must:
1. URI-decode the `payload` param.
2. Parse it as JSON.
3. Extract the `authToken` string field.
4. Validate it as a JWT using the `JWT_SECRET` env var.
5. If any step fails, return HTTP 401 and close the connection — no WebSocket upgrade, no NATS access.

### JWT Claims

The JWT is expected to be signed with `HS256`. For this phase, the server validates:
- **Signature** (using `JWT_SECRET`)
- **`exp`** (expiry) — reject if expired
- **`iat`** (issued at) — must be present

The `sub` claim (user/tenant identifier) is extracted and attached to the connection context so it can be used for future per-user audit logging. No other claims are required in this phase.

### Development Mode

If `JWT_SECRET` is set to the literal string `"dev-secret-change-me"` (the default), the server logs a one-time `WARN` at startup:
```
WARN jwt_secret_is_default — using insecure development JWT secret; set JWT_SECRET in production
```

---

## Repository Changes (after this phase)

```
server/src/
├── auth.rs              (new: JWT validation, Claims struct, AuthError)
├── config.rs            (updated: JWT_SECRET field)
└── ws_handler.rs        (updated: auth check before WS upgrade)
server/tests/
└── auth_integration.rs  (new: full WS auth acceptance tests)
Cargo.toml               (updated: add jsonwebtoken, chrono)
```

---

## Steps

### Step 4.1 — JWT Validation Logic (`auth.rs`)

**Goal:** A pure function that validates a JWT string, returns typed claims on success, and returns a typed error on any failure.

**Implementation:**

Create `server/src/auth.rs`:

```rust
use jsonwebtoken::{decode, DecodingKey, Validation, Algorithm};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Claims {
    pub sub: Option<String>,  // subject (user id / tenant id)
    pub exp: u64,             // expiry (unix timestamp)
    pub iat: u64,             // issued at (unix timestamp)
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("missing authToken in payload")]
    MissingToken,
    #[error("payload is not valid JSON: {0}")]
    InvalidPayloadJson(serde_json::Error),
    #[error("authToken JWT validation failed: {0}")]
    InvalidToken(jsonwebtoken::errors::Error),
    #[error("JWT has expired")]
    TokenExpired,
}

pub fn validate_jwt(token: &str, secret: &str) -> Result<Claims, AuthError> {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.validate_exp = true;
    validation.required_spec_claims = ["exp", "iat"].iter().map(|s| s.to_string()).collect();

    decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .map(|data| data.claims)
    .map_err(|e| match e.kind() {
        jsonwebtoken::errors::ErrorKind::ExpiredSignature => AuthError::TokenExpired,
        _ => AuthError::InvalidToken(e),
    })
}

pub fn extract_token_from_payload(payload_json: &str) -> Result<String, AuthError> {
    let v: serde_json::Value = serde_json::from_str(payload_json)
        .map_err(AuthError::InvalidPayloadJson)?;
    v.get("authToken")
        .and_then(|t| t.as_str())
        .map(|s| s.to_string())
        .ok_or(AuthError::MissingToken)
}
```

**Acceptance Criteria:**
- A valid, non-expired JWT signed with the correct secret returns `Ok(Claims)`.
- A JWT with wrong secret returns `Err(InvalidToken)`.
- An expired JWT returns `Err(TokenExpired)`.
- A payload JSON with no `authToken` field returns `Err(MissingToken)`.
- A non-JSON payload string returns `Err(InvalidPayloadJson)`.

**Tests:**

```
test_validate_valid_jwt
  Generate JWT with exp = now + 3600, iat = now, signed with "test-secret".
  validate_jwt(token, "test-secret").
  Assert: Ok(Claims { exp, iat, sub: None }).

test_validate_with_sub_claim
  Generate JWT with sub="user-123".
  validate_jwt.
  Assert: Ok(Claims { sub: Some("user-123"), ... }).

test_validate_wrong_secret
  Generate JWT signed with "secret-A".
  validate_jwt(token, "secret-B").
  Assert: Err(AuthError::InvalidToken).

test_validate_expired_jwt
  Generate JWT with exp = now - 3600.
  validate_jwt.
  Assert: Err(AuthError::TokenExpired).

test_validate_malformed_token
  validate_jwt("not.a.jwt", "secret").
  Assert: Err(AuthError::InvalidToken).

test_validate_empty_token
  validate_jwt("", "secret").
  Assert: Err(AuthError::InvalidToken).

test_extract_token_valid_payload
  extract_token_from_payload(r#"{"authToken":"abc.def.ghi"}"#).
  Assert: Ok("abc.def.ghi").

test_extract_token_missing_field
  extract_token_from_payload(r#"{"userId":"123"}"#).
  Assert: Err(AuthError::MissingToken).

test_extract_token_null_value
  extract_token_from_payload(r#"{"authToken":null}"#).
  Assert: Err(AuthError::MissingToken).

test_extract_token_invalid_json
  extract_token_from_payload("not-json").
  Assert: Err(AuthError::InvalidPayloadJson).
```

**Coverage target:** 100% of `auth.rs`.

---

### Step 4.2 — Auth Gate in WebSocket Handler

**Goal:** The WebSocket upgrade handler validates auth before upgrading. Unauthenticated requests receive HTTP 401 with a JSON error body; the WebSocket connection is never opened.

**Implementation:**

Update `ws_handler.rs`:

1. Extract the `payload` query param (URL-decoded).
2. If `payload` is absent but a JWT is required (i.e. `JWT_SECRET != "dev-secret-change-me"` config sentinel, or more cleanly: always require auth and provide a helper JWT for dev), return HTTP 401 with body `{"error":"missing_payload"}`.
3. Call `auth::extract_token_from_payload(&payload)`.
4. Call `auth::validate_jwt(&token, &config.jwt_secret)`.
5. On any `AuthError`:
   - Log `auth_failed storeId={} error={}` at `WARN`.
   - Return HTTP 401 with body `{"error":"<error_kind>"}`.
6. On success:
   - Log `auth_success storeId={} sub={}`.
   - Store `Claims` in the WS connection context (pass to push/pull handlers for future use).
   - Proceed with WebSocket upgrade.

**Acceptance Criteria:**
- WS connection with a valid JWT succeeds (HTTP 101 Upgrade).
- WS connection with no `payload` param returns HTTP 401.
- WS connection with a payload missing `authToken` returns HTTP 401.
- WS connection with an expired JWT returns HTTP 401.
- WS connection with a JWT signed by the wrong secret returns HTTP 401.
- Server logs `auth_failed` on all rejection cases.
- Server logs `auth_success` on successful connections.

**Tests:**

*Integration tests (`server/tests/auth_integration.rs`):*
```
test_ws_connect_valid_jwt
  Generate valid JWT.
  Construct WS URL with payload={"authToken":"<jwt>"}.
  Connect WebSocket.
  Assert: handshake succeeds (no error from connect).

test_ws_connect_no_payload_param
  Connect to ws://localhost:PORT?storeId=test&transport=ws (no payload).
  Assert: HTTP response status == 401.

test_ws_connect_missing_auth_token_in_payload
  Connect with payload={"userId":"x"} (no authToken).
  Assert: HTTP response status == 401.

test_ws_connect_expired_jwt
  Generate JWT with exp = now - 1.
  Assert: HTTP response status == 401.

test_ws_connect_wrong_secret
  Generate JWT signed with "wrong-secret"; server uses "correct-secret".
  Assert: HTTP response status == 401.

test_ws_connect_malformed_payload_json
  Connect with payload=not-json.
  Assert: HTTP response status == 401.

test_ws_after_auth_push_works
  Valid JWT. Connect WS. Send Push. Assert: Success response.

test_ws_after_auth_pull_works
  Valid JWT. Connect WS. Send Pull. Assert: Chunk + End.
```

**Coverage target:** 100% of auth gate path in `ws_handler.rs`.

---

### Step 4.3 — Configuration (`config.rs` update)

**Goal:** JWT secret is loaded from the `JWT_SECRET` environment variable with a clear dev default and a startup warning.

**Implementation:**

Update `server/src/config.rs`:
- Add `jwt_secret: String` field, sourced from `JWT_SECRET` env var, default `"dev-secret-change-me"`.
- In `main.rs`, after loading config, check:
  ```rust
  if config.jwt_secret == "dev-secret-change-me" {
      tracing::warn!("jwt_secret_is_default — using insecure development JWT secret; set JWT_SECRET in production");
  }
  ```

Update `docker-compose.yml`:
- Add `JWT_SECRET: ${JWT_SECRET:-dev-secret-change-me}` to the server env.

Update `.env.example`:
- Add `JWT_SECRET=your-production-secret-here`.

**Acceptance Criteria:**
- Starting the server without `JWT_SECRET` set logs the dev-secret warning.
- Setting `JWT_SECRET=production-secret` in the environment causes no warning.
- `config.jwt_secret` equals exactly what `JWT_SECRET` is set to.

**Tests:**
```
test_config_default_jwt_secret
  Unset JWT_SECRET.
  Config::from_env().
  Assert: jwt_secret == "dev-secret-change-me".

test_config_custom_jwt_secret
  Set JWT_SECRET="my-secret".
  Config::from_env().
  Assert: jwt_secret == "my-secret".
```

---

### Step 4.4 — Docker Compose Update

**Goal:** The full stack works end-to-end with auth when run via Docker Compose.

**Implementation:**
- Update `docker-compose.yml` server service with `JWT_SECRET` env var.
- Add a healthcheck variant that tests an authenticated connection (curl with a pre-generated dev token or just the health endpoint — auth only applies to WS, not `/health`).

**Acceptance Criteria:**
- `docker compose up --build` starts cleanly.
- A WebSocket connection with a valid JWT (signed by `dev-secret-change-me`) succeeds.
- A connection without auth returns 401.
- The `/health` endpoint still works without auth.

---

## Load Tests (Auth-Specific)

Create `server/tests/load/auth_load.rs`:

```
test_1000_auth_validations_per_second
  Generate 1,000 JWTs (valid, pre-generated — no network involved).
  Call validate_jwt for each in a tight loop.
  Measure: time for all 1,000.
  Assert: total time < 200ms (> 5,000 validations/sec).
  Note: JWT validation is pure CPU; this ensures it is not a bottleneck relative to NATS I/O.

test_100_concurrent_ws_connections_with_auth
  Spawn 100 Tokio tasks simultaneously, each opening a WS connection with a valid unique JWT.
  Assert: all 100 connections succeed within 5 seconds.
  Assert: server stays healthy (health endpoint returns 200) after all connections close.
```

---

## Security Considerations (Notes for Implementation)

- Tokens are never logged. Log entries use `sub` (from claims) at most.
- The `JWT_SECRET` env var is never included in log output.
- `exp` validation is always enabled — there is no bypass.
- The server does not issue JWTs; it only validates them. JWT issuance is the responsibility of your application's auth system.
- For production use, `JWT_SECRET` must be a cryptographically random string of at least 32 bytes.

---

## Coverage & Quality Requirements

| Requirement | Target |
|---|---|
| Line coverage (`cargo-llvm-cov`) | 100% of `auth.rs`, auth paths in `ws_handler.rs`, `config.rs` |
| Clippy warnings | Zero |
| `cargo fmt` | No diff |
| Test command | `cargo test` passes (all unit + integration) |
| Security | No secrets in logs, `exp` always validated |

---

## Definition of Done

- [ ] `cargo test` passes including all auth integration tests.
- [ ] `cargo llvm-cov` reports 100% coverage on `auth.rs` and auth paths in `ws_handler.rs`.
- [ ] Connecting without a JWT (or with invalid/expired JWT) returns HTTP 401.
- [ ] Valid JWT allows Push and Pull to function end-to-end (from Phase 3).
- [ ] `docker compose up` starts cleanly; auth works in the full stack.
- [ ] `test_100_concurrent_ws_connections_with_auth` passes.
- [ ] `test_1000_auth_validations_per_second` passes (< 200ms for 1,000 validations).
- [ ] No secrets appear in server log output.
