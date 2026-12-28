# FeathersAILab

A controlled **Kotlin + JUnit 5** experiment testing **Michael Feathers' Characterization-Tests-First workflow** (*Working Effectively with Legacy Code*, 2004) with AI coding agents (**Antigravity + Claude Code**) on a realistic, untested legacy module (`LegacySyncManager`).

> **Note:** Synthetic legacy code built solely for this experiment—no proprietary or production code.

---

## The Story
When you ask an AI coding agent to *"refactor this messy untested file"*, it often produces clean code and passing tests—while quietly changing subtle behaviors that callers rely on. This lab tests whether applying Michael Feathers' 5-step workflow before refactoring catches drift that a direct AI refactor misses.

## Experiment Branches
Cut from `tag: legacy-baseline` (`9dff155`, ~280-line untested `LegacySyncManager` with 10 mobile offline-sync & retry quirks):

1. **`exp/direct-refactor`** (`0e5b07f`): Fresh blind agent refactored directly and wrote 38 tests in a single commit.
2. **`exp/feathers-workflow`**: Strict 5-step workflow from [`docs/FEATHERS_AI_PLAYBOOK.md`](./docs/FEATHERS_AI_PLAYBOOK.md):
   - **Step 2 (`da19141`):** Minimal DI seam extraction (`+30 / -25` lines, zero logic changes).
   - **Step 3 (`721f9f2`):** 40 characterization tests written with `src/main/` strictly frozen (**100% line / 99% branch coverage**).
   - **Step 4 (`a9cbf7b`):** Independent **Claude Code** audit found the 1 missed branch + 6 unpinned behavioral risks; pinned to **100% branch coverage (104/104)** with 47 tests—still zero edits to `src/main/`.
   - **Step 5 (`ae20193`):** Modularized `LegacySyncManager` into 6 focused classes under locked assertions (`git diff -- src/test/` = **0 lines changed**).

## Headline Results
Full breakdown in [`docs/EXPERIMENT_RESULTS.md`](./docs/EXPERIMENT_RESULTS.md):

| Check | `exp/direct-refactor` | `exp/feathers-workflow` |
| :--- | :---: | :---: |
| Hidden Behavior Oracle (20 tests) | 20 / 20 | **20 / 20** |
| Pre-refactor legacy branch coverage | 0% | **100.0% (104/104)** |
| Real behavioral/API drifts found in Claude Code audit | **3 drifts** | **0 drifts** |
| Test assertions modified during refactor | N/A (written together) | **0 lines changed** |

## Running Locally
```bash
./gradlew test jacocoTestReport
```
Requires JDK 17+.
