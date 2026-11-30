# Phase 4: Dedicated `/admin` Portal & Separation from Testing Dashboard

> **Goal:** Cleanly separate the testing/player lab (`/`) from platform operations (`/admin`), transforming `/admin` into an integral, ArgoCD-inspired control-plane web console with authentication gate, live health/queue/cost monitoring, interactive multi-cloud storage + CORS studio, declarative YAML diff/rollback, audit explorer, and an interactive Setup Assistant / Blueprint Exporter.

**Spec Reference:** [Control Plane Master HLD](./README.md) · **Depends On:** Phase 1 & Phase 2 (works seamlessly alongside Phase 3 `streamctl`)

---

## Global Constraints
- `web/index.html` + `web/app.js` (served at `/`) MUST contain **zero admin/control-plane forms or tabs** (remove `#tab-panel-manifest` and `#r2-config-card`); `/` stays purely the Video Player, Upload Test, & ABR Diagnostics Lab.
- `web/admin/` (served cleanly at `/admin` and `/admin/*`) MUST use zero external CDN runtime trackers or heavy framework build toolchains unless strictly self-contained (clean vanilla ES modules + crisp CSS matching dark/ArgoCD ops aesthetic, zero build-step breakage in Docker).
- Admin bearer/bootstrap tokens MUST live in memory / optional `sessionStorage` only when explicitly toggled ("Remember in this tab session"), NEVER leaked in URL query params or DOM attributes, and cleared cleanly on Sign Out or `401`.
- Every interactive configuration screen syncs bi-directionally with the live Declarative YAML Manifest and runs server-side dry-run diffs before applying.

## Review Focus (Top 5 Edge Cases & Failure Modes)
1. **Unauthenticated direct navigation to `/admin`:** Landing on `/admin` without a valid token MUST show the Admin Login Gate (verifying token live against `GET /v1/admin/overview` rather than storing unverified strings) and reveal zero cluster topology/secrets until authenticated.
2. **Stale form overwrites or accidental credential wipe on edit:** Editing an existing Storage Profile's `delete_raw_after_ready` or `public_base_url` in `/admin` with blank `secret_access_key` MUST call metadata patch / `secret://profile/<id>` so stored encrypted keys stay intact.
3. **Browser CORS misconfiguration masked by green "Connection Probe":** When a developer configures R2/S3/Azure/GCS in `/admin`, the UI MUST prominently provide both **"Test CRUD"** AND **"Test Browser Playback (CORS + Range)"** — and if CORS fails, display an instant one-click copyable CORS JSON policy + option to toggle Direct Proxy Mode.
4. **Isolated `admin_listen_addr` routing edge case:** When `public_expose_admin = false` on `:8080`, navigating to `http://host:8080/admin` MUST NOT serve admin assets or fall back to player SPA unexpectedly (`404`/`403`), while `http://admin-host:9090/admin` loads cleanly with relative API fetches (`window.location.origin`).
5. **Diff & Rollback confirmation UX:** Clicking **Apply** or **Rollback** MUST preview the exact dry-run diff (`compute_manifest_diff` lines + warnings) before executing the mutation so operators never blindly trigger production drift.

---

## File Structure

| Action | File | Responsibility |
| :--- | :--- | :--- |
| Modify | `web/index.html`, `web/app.js`, `web/styles.css` | Remove `#nav-tab-manifest`, `#tab-panel-manifest`, `#r2-config-card`, and storage config modals from `/`. Leave only Watch/Player, Library/Upload, and ABR/HTTP Lab + a clean optional link to open `/admin` if running in single-port mode. |
| Create | `web/admin/index.html` | Dedicated Control Plane shell (`/admin`) with Login Gate, Left Sidebar Navigation (Overview & Monitoring, Architecture Topology, Storage & CORS Studio, Workers & Compute, Auth & Media Policy, Manifests & Rollback, Audit Logs, Setup Assistant), and top health indicator. |
| Create | `web/admin/admin.css` | Dedicated production control-plane design system (clean ops layout, status badges, SVG topology graph nodes, diff viewer styling, responsive tables). |
| Create | `web/admin/admin.js` | Modular API client + Auth session controller + polling overview monitor + multi-cloud form state + YAML diff/apply + Blueprint exporter. |
| Modify | `crates/stream-api/src/routes/mod.rs` | Ensure `/admin` and `/admin/` cleanly serve `web/admin/index.html` (and static assets under `/admin/*`) on the admin-enabled router, and reject `/admin*` cleanly when `public_expose_admin == false`. |
| Modify | `Dockerfile` | Copy `web/admin/` into `/app/web/admin/` for `control-plane` & `all-in-one` targets (exclude `web/` completely from `worker`). |

---

## `/admin` Console Sections (ArgoCD-Inspired Architecture)

1. **Overview & Live Monitoring (Home):**
   * Real-time cluster health cards: API Liveness/Readiness, DB Engine (`SQLite`/`Postgres`), Queue Depth (`queued`, `running`, `failed`, `completed`), Oldest Pending Job Age, Active Worker Leases, Staging Disk Pressure Alert, and **Cost Optimization Warnings** (e.g., profiles storing raw sources forever).
   * Live Job Queue Table with stage telemetry (`downloading_source`, `transcoding`, `packaging`, `uploading_artifacts`) and one-click **Retry** / **Cancel**.
2. **Architecture & Attachment Topology (Interactive Visual Diagram):**
   * ArgoCD-style node graph showing **Ingress/Auth IDP** -> **Control Plane API** -> **Queue/Metadata** -> **Workers (Embedded / EKS / ECS / Webhook)** -> **Active Storage Backends** with live healthy/degraded/unconfigured indicators. Clicking any node jumps straight to its configurator.
3. **Storage & CORS Studio (All Cloud Providers):**
   * Dedicated provider-aware CRUD forms for **Cloudflare R2**, **AWS S3**, **Azure Blob**, **Google Cloud Storage**, and **LocalFS**.
   * Per-profile **Default Upload** switch, **`delete_raw_after_ready`** cost toggle, **Delivery Mode** (`redirect` / `proxy` / `cdn`), **Test CRUD**, and **Verify Browser Playback (CORS + Range)** diagnostic button with copyable CORS rules on failure.
4. **Workers, Compute & Media Policies:**
   * Configure **Dispatch Trigger Policy** (`embedded`, `kubernetes_job`, `ecs_task`, `external_webhook`), concurrency/disk thresholds, **Auth/OIDC** (`mode`, `issuer`, `jwks_uri`, `audience`, `tenant_claim`), and **Media Ladder / Remux / AES-128 Encryption** defaults — all syncing straight to `RuntimePolicy`.
5. **Declarative Manifests & Revision Rollback:**
   * Syntax-clean YAML editor showing active redacted manifest (`DeploymentManifest` or modular bundle), **Dry-Run Diff Viewer** (`+` / `-` / `~` summary + warnings), **Apply**, and **Immutable Revision Timeline** with one-click **Rollback**.
6. **Security Audit Trail:**
   * Filterable immutable log table from `GET /v1/audit/events` (`actor`, `action`, `target`, `outcome`, `source_ip`, `timestamp`).
7. **Environment Setup Assistant ("At Every Step We Will Help"):**
   * Guided wizard that takes the developer's choices (Target Platform: `Docker Compose`, `Kubernetes + KEDA`, `ECS Fargate`, `EC2 Systemd`; DB: `Postgres` / `SQLite`; Worker Mode: `On-Demand worker-once` / `Continuous pool`) and fetches live, zero-hardcoding manifests & exact `streamctl` commands from `GET /v1/admin/blueprints/{target}` with copy/download buttons.

---

## Bite-Sized Implementation Tasks

### Task 1: Isolate Routes in `stream-api` & Clean Up `web/index.html`
* **Steps:**
  1. Write failing router test asserting `/` returns testing studio HTML **without** `manifest-yaml-input` / `r2-config-card`, while `/admin` serves dedicated admin console HTML (and returns `404` on public port when `public_expose_admin = false`).
  2. Strip `#tab-panel-manifest` / `#r2-config-card` and associated admin JS handlers from `web/index.html` & `web/app.js`.
  3. Wire explicit `/admin` static serving in `crates/stream-api/src/routes/mod.rs`.
  4. Verify tests & `node --check web/app.js`.

### Task 2: Build Dedicated `/admin` Console (`web/admin/index.html`, `admin.css`, `admin.js`)
* **Steps:**
  1. Build semantic HTML shell + Login Gate + CSS ops theme (`web/admin/index.html`, `admin.css`).
  2. Implement `admin.js` API client (`401` interceptor returning cleanly to login gate), live polling loop (paused cleanly when tab hidden), SVG Topology Map renderer, Storage/CORS Studio, Workers/Media/Auth policy forms, Manifest Dry-Run/Apply/Rollback UI, Audit viewer, and Setup Assistant blueprint fetcher.
  3. Verify `node --check web/admin/admin.js`, DOM ID cross-check (every `getElementById` in `admin.js` exists in `web/admin/index.html`), and zero hardcoded URLs/secrets.

### Task 3: End-to-End UI + Control-Plane Integration Verification
* **Steps:**
  1. Run full workspace tests + Rust router tests + Docker multi-target build (`control-plane` & `worker`).
  2. Serve live app locally/EC2 and verify end-to-end flows:
     * `/` loads cleanly as pure testing player studio.
     * `/admin` gates unauthenticated user -> accepts admin token -> displays live queue & R2 profile -> runs Browser Playback CORS verification -> exports Kubernetes/Compose blueprint -> performs dry-run manifest diff + rollback -> parity check with `streamctl get manifest`.

---

## Testing & Verification Plan
* **Automated Checks:** `node --check` on both `web/app.js` and `web/admin/admin.js`; automated DOM-ID contract script verifying zero missing IDs; Axum route isolation tests (`/` vs `/admin` vs `public_expose_admin = false`).
* **Browser Verification:** Real browser check (via `browser` agent or Playwright/DevTools) on Login Gate, Overview charts/KPIs, Storage CRUD + CORS probe output, Manifest Diff/Rollback, Blueprint copy, and checking zero console/network `500` errors.

## Senior Audit & Review Checklist
- [ ] Zero admin mutation panels or manifest editors remain inside `/` (`web/index.html`).
- [ ] `/admin` leaks zero state prior to valid authentication and handles expired/invalid tokens gracefully.
- [ ] Editing a storage profile without re-entering secret keys preserves stored encrypted secrets.
- [ ] Both `web/admin/` UI and `streamctl` CLI produce identical redacted manifest state and audit log entries.
- [ ] `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, all workspace tests, and Docker multi-target builds pass cleanly.
