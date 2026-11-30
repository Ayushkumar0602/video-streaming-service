# Control Plane, `streamctl` CLI & Split Container Images Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan phase-by-phase and task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver a zero-hardcoding streaming platform split into clean `control-plane` and `worker` container images, an isolated `/admin` ops console, live queue/CORS/cost observability, and an ArgoCD-style `streamctl` developer CLI.

**Architecture:** `crates/stream-core` holds pure modular manifest schemas (`ManifestResource`), segregated repository/resolver/executor ports, and validation invariants. `stream-api` exposes isolated control-plane, telemetry, CORS playback probe, and blueprint generation endpoints, while `streamctl` compiles against `stream-core` to provide parity terminal workflows (`login`, `apply -f <file|dir> -R`, `diff`, `rollback`, `jobs watch`, `blueprint`).

**Tech Stack:** Rust (`tokio`, `axum`, `sqlx` SQLite/Postgres, `clap`, `serde_yaml`, `opendal`, `ring`), Docker multi-stage targets, vanilla modular HTML/CSS/JS for `/admin`.

**Baseline Backup Tag:** `v0.5-control-plane-baseline` (`ccaf516`)

---

## Phase Index & Detailed Specs

The complete architecture spec, codebase flaw audit, and bite-sized implementation, testing, security, and review plans live in:

1. **Master High-Level Design & Flaw Audit:** [docs/plan/control-plane/README.md](../../plan/control-plane/README.md)
2. **Phase 1 — Modular Manifests, Rollback Re-Sync, `--claim-next` Worker & Split Images:** [docs/plan/control-plane/phase-1-core-box-contract-split-images-and-runtime-policy.md](../../plan/control-plane/phase-1-core-box-contract-split-images-and-runtime-policy.md)
3. **Phase 2 — Live Monitoring Overview, Bucket CORS/Range Probe, Dispatch Bridge, Isolated Admin Port & Blueprint API:** [docs/plan/control-plane/phase-2-control-plane-observability-and-blueprint-api.md](../../plan/control-plane/phase-2-control-plane-observability-and-blueprint-api.md)
4. **Phase 3 — `streamctl` Developer CLI (ArgoCD Workflow):** [docs/plan/control-plane/phase-3-streamctl-cli-argocd-workflow.md](../../plan/control-plane/phase-3-streamctl-cli-argocd-workflow.md)
5. **Phase 4 — Dedicated `/admin` Console & Clean Separation from Testing Dashboard:** [docs/plan/control-plane/phase-4-dedicated-admin-portal-and-clean-separation.md](../../plan/control-plane/phase-4-dedicated-admin-portal-and-clean-separation.md)
