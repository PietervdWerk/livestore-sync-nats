#!/usr/bin/env bash
# ralph.sh — Autonomous step-by-step build loop for livestore-sync-nats
#
# Usage:
#   ./ralph.sh --model <model>            — run up to 50 iterations (default)
#   ./ralph.sh --model <model> 10         — run up to 10 iterations
#   ./ralph.sh --model <model> once       — run exactly one iteration (HITL mode, watch what it does)
#
# Prerequisites:
#   - devbox shell must be active (provides cargo, bun, task, etc.)
#   - Docker must be running (required for integration tests in phases 3+)
#   - opencode must be installed: bun install -g opencode-ai
#
# Best practices applied (sources: aihero.dev, understandingdata.com/posts/ralph-loop):
#   - Each iteration spawns a FRESH opencode session — no context accumulation
#   - State lives in git + progress.md, NOT in the conversation
#   - One step per iteration (fits one context window cleanly)
#   - Strict feedback loops: task ci:fast must pass before any commit
#   - Phase gate: task ci (integration + coverage) must pass before moving phases
#   - Compound phase: agent updates AGENTS.md with learnings each iteration
#   - Completion sigil: agent outputs <promise>COMPLETE</promise> when all done
#   - Max iterations cap prevents runaway cost
#   - Set -e so any script error exits cleanly

set -euo pipefail

# ─── Config ───────────────────────────────────────────────────────────────────

MAX_ITERATIONS=50
PROGRESS_FILE="progress.md"
COMPLETION_SIGIL="<promise>ALL_STEPS_AND_PHASES_COMPLETE</promise>"
BLOCKED_SIGIL="<promise>BLOCKED:"
MODEL=""

# ─── Args ─────────────────────────────────────────────────────────────────────

while [[ $# -gt 0 ]]; do
  case "${1:-}" in
    --model)
      MODEL="${2:?--model requires a value}"
      shift 2
      ;;
    once)
      MAX_ITERATIONS=1
      echo "▶ HITL mode: running one iteration. Review the output before running again."
      shift
      ;;
    *)
      MAX_ITERATIONS="$1"
      shift
      ;;
  esac
done

if [[ -z "$MODEL" ]]; then
  echo "Error: --model <model> is required."
  echo "Example: ./ralph.sh --model claude-sonnet-4-5"
  exit 1
fi

# ─── Bootstrap progress file if missing ───────────────────────────────────────

if [[ ! -f "$PROGRESS_FILE" ]]; then
  cat > "$PROGRESS_FILE" << 'EOF'
# Ralph Loop Progress

This file is the shared memory between loop iterations.
Each iteration appends a summary of what was done.
The agent reads this file at the start of every iteration to avoid re-doing work.

## Completed Steps

<!-- Agent appends entries here after each completed step -->
EOF
  echo "✓ Created $PROGRESS_FILE"
fi

# ─── Prompt ───────────────────────────────────────────────────────────────────
# This prompt is the core of the Ralph Loop.
# It is fed fresh to a new opencode session on every iteration.
# Keep it tight — every token here comes out of the context budget.

read -r -d '' PROMPT << 'PROMPT_EOF' || true
Read these files before doing anything else:
1. AGENTS.md — project rules, conventions, quality standards
2. prd.json — the task list (your state machine: find the first item where "passes": false)
3. progress.md — running log of what has been done so far

Your job is to implement exactly ONE task: the first entry in prd.json where "passes" is false.

## Finding your task

- Parse prd.json. Tasks are ordered. Find the FIRST object with "passes": false.
- That object's "id" is your step (e.g. "1.3"), "title" is what to build.
- Read the "spec" file listed in the task (e.g. docs/phase-1-foundation.md) for the full implementation details of that step.
- Do NOT work on any other task, even if it looks small.

## Implementing the task

- Read the full step spec from the "spec" file before writing any code.
- Implement exactly what it says — no more, no less.
- Write every test listed in the task's "tests" field. Do not skip any.

## Feedback loops (run in this order, fix before continuing)

For server (Rust) tasks:
1. `task server:fmt:check`  — if it fails, run `task server:fmt` then re-check
2. `task server:lint`       — fix all warnings, zero tolerance (-D warnings)
3. `task server:test:unit`  — all must pass
4. `task server:coverage:check` — 100% line coverage on new/changed files

For client (TypeScript) tasks:
1. `task client:fmt:check`  — if it fails, run `task client:fmt` then re-check
2. `task client:lint`       — zero tsc errors
3. `task client:test:unit`  — all must pass
4. `task client:coverage`   — 100% branch coverage on src/index.ts

Do NOT commit if any feedback loop fails. Fix the issue first, then re-run all loops.

## Phase gate (last step of a phase only)

When the task you just completed is the last step of its phase (e.g. "1.5" completes phase 1):
- Run `task ci` (full pipeline: fmt + lint + all tests + coverage + integration)
- Fix anything that fails before marking the task done
- This gate must pass before the phase is considered complete

## Marking the task done

After all feedback loops pass and you have committed:
1. Update prd.json: set "passes": true for the task you just completed.
2. Commit the prd.json change together with the implementation (single commit is fine).

Commit message format: Conventional Commits — `<type>(phase-N): <short description>`
Where `<type>` is one of: `feat`, `fix`, `test`, `refactor`, `chore`, `docs`.
Include the step in the commit body or as a footer: `step: N.X`
Examples:
  `feat(phase-1): add health endpoint`  (body: `step: 1.3`)
  `test(phase-2): add ping/pong round-trip test`

## Compound phase (mandatory every iteration)

After committing, update AGENTS.md with anything discovered this iteration:
- A surprising behaviour in a dependency (e.g. axum quirk, serde edge case)
- A pattern that worked well and should be reused
- A mistake to avoid in future steps

Keep entries to 1-3 lines. This is what compounds value across iterations.

## Updating progress.md

Append one short entry:
```
### <date> — step <id>: <title>
- What was implemented
- Tests written
- Learnings added to AGENTS.md (if any)
```

## Completion and blocking

If ALL tasks in prd.json have "passes": true AND `task ci` passes clean:
Output exactly: <promise>ALL_STEPS_AND_PHASES_COMPLETE</promise>

If you are blocked by something requiring human input (missing secret, broken external service, unresolvable spec ambiguity):
Output exactly: <promise>BLOCKED: <one sentence explanation></promise>

Do not ask questions. Make reasonable decisions and keep going.
PROMPT_EOF

# ─── Main loop ────────────────────────────────────────────────────────────────

echo ""
echo "══════════════════════════════════════════════════════"
echo "  Ralph Loop — livestore-sync-nats"
echo "  Max iterations: $MAX_ITERATIONS"
echo "══════════════════════════════════════════════════════"
echo ""

for ((i = 1; i <= MAX_ITERATIONS; i++)); do
  echo "────────────────────────────────────────────────────"
  echo "  Iteration $i / $MAX_ITERATIONS  —  $(date '+%H:%M:%S')"
  echo "────────────────────────────────────────────────────"

  # Run opencode with a fresh session each time (-p = print/non-interactive)
  # Each call gets a clean context window — this is the core Ralph principle
  result=$(opencode run --model "$MODEL" "$PROMPT") || {
    echo "⚠ opencode exited with a non-zero status on iteration $i. Stopping."
    exit 1
  }

  echo "$result"
  echo ""

  # Check for completion sigil
  if echo "$result" | grep -qF "$COMPLETION_SIGIL"; then
    echo "══════════════════════════════════════════════════════"
    echo "  ✓ ALL PHASES COMPLETE after $i iteration(s)"
    echo "══════════════════════════════════════════════════════"
    exit 0
  fi

  # Check for blocked sigil
  if echo "$result" | grep -qF "$BLOCKED_SIGIL"; then
    blocked_reason=$(echo "$result" | grep -oP '(?<=BLOCKED: ).*(?=</promise>)' || echo "see output above")
    echo "══════════════════════════════════════════════════════"
    echo "  ✋ BLOCKED after $i iteration(s)"
    echo "  Reason: $blocked_reason"
    echo "  Fix the blocker, then re-run: ./ralph.sh"
    echo "══════════════════════════════════════════════════════"
    exit 1
  fi

  # Brief pause between iterations to avoid hammering the API
  if [[ $i -lt $MAX_ITERATIONS ]]; then
    sleep 2
  fi
done

echo ""
echo "══════════════════════════════════════════════════════"
echo "  ⚠ Reached max iterations ($MAX_ITERATIONS) without completing."
echo "  Check progress.md and git log, then re-run: ./ralph.sh"
echo "══════════════════════════════════════════════════════"
exit 0
