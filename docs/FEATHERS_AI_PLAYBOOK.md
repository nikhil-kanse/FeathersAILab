# The Feathers + AI Legacy Refactor Playbook

A practical 5-step playbook applying Michael Feathers' *Working Effectively with Legacy Code* (2004) workflow to AI coding agents (Antigravity, Claude Code, Cursor, etc.).

## Why AI Breaks Legacy Code During Refactors
When you tell an AI *"refactor this messy file without changing behavior"*, it sees weird edge cases (off-by-one retry caps, unusual HTTP 409 handling, uncapped Retry-After headers, silent exception swallowing) and assumes they are bugs—silently "fixing" behaviors that downstream callers rely on.

## The 5-Step Protocol

### Step 1 — Map Change Points & Observable Behaviors (Read-Only)
Ask the agent to inspect the file and list:
- Every public entry point, mutable field, and side effect (storage, network, callbacks, clock).
- Every branch and implicit quirk.
- **Rule:** Zero edits to production code.

### Step 2 — Extract Minimal Seams (Mechanical Only)
If the code talks directly to `System.currentTimeMillis()`, static singletons, or concrete HTTP/DB clients:
- Introduce the smallest possible injection seam (e.g. constructor parameters with defaults delegating to the existing service locator/singletons) so callers keep working unchanged.
- **Rule:** Zero behavioral or control-flow changes.

### Step 3 — Generate Characterization Tests (Lock Current Behavior)
Ask the agent to write JUnit/Vitest characterization tests pinning down **what the code actually does today**—weird quirks and all:
- Explicitly instruct: *"Do NOT fix any bugs or clean up edge cases. Document current observable behavior verbatim."*
- Run tests + coverage (JaCoCo / Istanbul) against the untouched legacy code and confirm **100% pass**.

### Step 4 — Adversarial Cross-Agent Audit of the Tests
Have a second model/session review **only the legacy file + characterization tests** with one prompt:
- *"Find every branch, boundary condition, ordering dependency, or side effect in the legacy code that could silently break without failing these tests. Add missing characterization tests. Still zero edits to production code."*

### Step 5 — Refactor Under Locked Assertions
Now allow the AI to refactor the production code into clean, modular, well-named classes/functions—with one hard rule:
- **Never edit or weaken an existing characterization test assertion during the refactor.**
- If a test fails, stop and decide explicitly: *accidental regression* (fix the refactor) vs. *intentional product change* (separate PR after refactor).
