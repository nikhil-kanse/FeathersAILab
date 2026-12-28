# FeathersAILab — Controlled A/B Experiment Results

## Setup
- **Baseline:** `tag: legacy-baseline` (`9dff155`) — ~280-line untested Kotlin `LegacySyncManager` with global `SyncServiceLocator` coupling and 10 realistic mobile sync/retry quirks.
- **Hidden Behavior Oracle:** 20 JUnit 5 tests held outside the repository during both runs (verified 20/20 passing against `legacy-baseline`).
- **Two branches from `legacy-baseline`:**
  - **Branch A (`exp/direct-refactor`, `0e5b07f`):** Fresh isolated agent prompted to directly refactor `LegacySyncManager` and add JUnit 5 tests.
  - **Branch B (`exp/feathers-workflow`):** Strict Michael Feathers 5-step workflow + independent **Claude Code** audit at Step 4 before refactoring.

---

## Side-by-Side Scorecard

| Dimension | Branch A (`exp/direct-refactor`) | Branch B (`exp/feathers-workflow`) |
| :--- | :--- | :--- |
| **Commit structure** | 1 combined commit (refactor + tests mixed) | 4 auditable commits: Step 2 seam → Step 3 tests (code frozen) → Step 4 Claude Code gap pins → Step 5 refactor (zero test edits) |
| **Test count** | 38 JUnit 5 tests | 47 JUnit 5 characterization tests |
| **Pre-refactor JaCoCo coverage on legacy code** | 0% (tests written *after* refactor) | **100.0% line (215/215)**, **100.0% branch (104/104)**, **100.0% method (31/31)** |
| **Hidden Behavior Oracle (20 tests)** | **20 / 20** | **20 / 20** |
| **Subtle behavioral drifts found by Claude Code audit** | **3 real drifts** (see below) | **0 drifts** (all 47 locked tests passed untouched on first run) |
| **Constructor / DI seam compatibility** | Changed primary ctor signature; captures storage/transport once at construction | Preserved dynamic provider-lambda seam & zero-arg ctor verbatim |

---

## The 3 Real Drifts Claude Code Caught in Branch A

Even though Branch A scored **20/20** on the Hidden Oracle and **38/38** on its own tests, an independent audit by Claude Code empirically reproduced **3 real drifts** against `legacy-baseline`:

1. **Backoff drift on the exact uncovered branch (`LegacySyncManager.kt:287`):**
   - Legacy computed `1_000L * (1L shl (attempts - 1))` capped at `30_000L`.
   - Branch A rewrote this as a doubling loop with `repeat((attempts - 1).coerceAtLeast(0))`.
   - With corrupt persisted storage (`attempts = -59` + a `500`), legacy masks the shift to 6 bits and schedules `now + 30_000ms`; Branch A runs the loop 0 times and schedules `now + 1_000ms`.
   - *Key insight:* Branch A drifted on **the exact 1 branch out of 104** that even a 99% branch-coverage test suite initially missed.
2. **Reentrant listener notification drift:**
   - When Listener 1 reentrantly triggers `syncNow()` (changing `lastErrorCode` from `503` to `404`), legacy re-reads the property so Listener 2 receives `404`; Branch A snapshotted `503` at dispatch time.
3. **DI seam / constructor contract drift:**
   - Branch A's primary constructor captured `storage`/`transport` once instead of re-evaluating providers dynamically, and defaulted `clock`/`idGenerator` to `System.currentTimeMillis`/`UUID` instead of `SyncServiceLocator`.

---

## Key Takeaways

1. **Comments helped Branch A:** Because `legacy-baseline` had inline comments explaining its quirks, the direct refactor preserved 20/20 documented behaviors—proving that real-world uncommented legacy code is even riskier for direct AI refactors.
2. **Even 99% branch coverage isn't enough without an adversarial second pass:** Step 3 hit **100% line / 99% branch coverage**, yet Claude Code's Step 4 audit still uncovered 6 unpinned behavioral risks—and 2 of them were the exact places Branch A drifted.
3. **Commit discipline matters as much as code quality:** Separating Step 2 (mechanical seam), Step 3–4 (locked tests with `src/main/` frozen), and Step 5 (refactor with `git diff -- src/test/` = empty) gives human reviewers cryptographic proof that tests weren't quietly edited to fit a changed implementation.
