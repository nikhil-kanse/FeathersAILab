# FeathersAILab

A controlled Kotlin + JUnit 5 experiment testing **Michael Feathers' Characterization-Tests-First workflow** with AI coding agents on a realistic, untested legacy module (`LegacySyncManager`).

> **Note:** Synthetic legacy code built solely for this experiment—no proprietary or production code.

## The Experiment
`LegacySyncManager` is a ~280-line tangled mobile offline sync & retry manager with zero baseline tests, global service-locator dependencies, and 10 realistic undocumented quirks (lost-ACK `409 ALREADY_APPLIED` deduplication, priority-safe queue eviction, in-place `UPDATE` coalescing, off-by-one retry caps, uncapped `429 Retry-After`, `401` auth pause, circuit-breaker aborts, in-flight cancellation, payload coercion, and storage-before-listener ordering).

We compare two branches cut from `tag: legacy-baseline` against a **20-test Hidden Behavior Oracle** (held outside agent context during both runs):
1. **`exp/direct-refactor`** — Ask AI directly to refactor cleanly and add unit tests.
2. **`exp/feathers-workflow`** — Follow [`docs/FEATHERS_AI_PLAYBOOK.md`](./docs/FEATHERS_AI_PLAYBOOK.md): extract minimal seams, lock behavior with characterization tests, run a cross-agent test audit, then refactor under locked assertions.

## Running Locally
```bash
./gradlew test jacocoTestReport
```
Requires JDK 17+.
