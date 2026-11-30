# Phase 3: `streamctl` Developer CLI (ArgoCD / kubectl-Style Control Plane)

> **Goal:** Deliver a standalone native Rust CLI binary (`streamctl`) enabling developers and CI/CD pipelines to manage contexts, apply single or multi-document/directory manifests with `${ENV_VAR}` interpolation, inspect dry-run diffs, probe storage/CORS health, control jobs, roll back revisions, and export deployment blueprints purely from the terminal.

**Spec Reference:** [Control Plane Master HLD](./README.md) · **Depends On:** Phase 1 & Phase 2

---

## Global Constraints
- `crates/streamctl` MUST reuse `stream-core` types (`ManifestResource`, `PlatformManifestV1`, `parse_manifest_stream`) directly so CLI and Control API share one compiled contract with zero schema drift.
- Secrets supplied via `${ENV_VAR}` placeholders in GitOps YAML files MUST be resolved client-side only right before TLS/HTTP API upload and NEVER written back to `~/.config/streamctl/config.toml`, stdout diffs, or disk logs.
- CLI context file (`~/.config/streamctl/config.toml`) MUST enforce `0600` POSIX permissions on Unix systems.
- Support both human-friendly colored/table output (`-o wide` / default) and machine-readable `-o json` / `-o yaml` for CI/CD automation, plus deterministic non-zero exit codes (drift detected on `--exit-code`, validation errors, auth failures).

## Review Focus (Top 5 Edge Cases & Failure Modes)
1. **Unset `${ENV_VAR}` in declarative YAML:** If a YAML file contains `${CLOUDFLARE_R2_SECRET}` and that env var is unset or empty, `streamctl` MUST abort cleanly before calling the API (never silently substitute empty string and overwrite valid secrets!).
2. **Applying a whole folder (`streamctl apply -f ./manifests -R`) with mixed file types & deterministic order:** Directory walk MUST skip non-YAML/JSON files cleanly, apply `StorageProfile`s before `DeploymentManifest` / `DispatchPolicy` referencing them (topological order), and report exact file + line/document index on parse failure.
3. **Printing secrets during `streamctl diff` or `-v` logging:** Any diff or dry-run preview MUST show `[REDACTED]` / `secret://profile/<id>` for credential fields, even when raw credentials were loaded from local env for upload.
4. **Cross-platform config directory & multiple environments (`dev`, `staging`, `prod`):** Context switching (`streamctl context use prod`) MUST cleanly isolate base URLs, CA/TLS verification options, and tokens (`X-Admin-Token` or `Bearer` JWT) and allow explicit `--context` / `STREAMCTL_CONTEXT` override per command without mutating the saved default context.
5. **Streaming `streamctl jobs watch` interrupted (`Ctrl-C`) or encountering transient 502 during API rolling restart:** Watch loop MUST retry transient `5xx`/network errors with exponential backoff and exit cleanly with `130`/`0` on `SIGINT`.

---

## File Structure

| Action | File | Responsibility |
| :--- | :--- | :--- |
| Modify | `Cargo.toml` | Add `"crates/streamctl"` to workspace members. |
| Create | `crates/streamctl/Cargo.toml` | CLI binary crate (`clap`, `reqwest`, `serde_yaml`, `serde_json`, `dirs`/`std::env`, `tokio`, `stream-core`). |
| Create | `crates/streamctl/src/main.rs` & `lib.rs` | `clap` command router (`login`, `context`, `get`, `apply`, `diff`, `rollback`, `storage`, `jobs`, `audit`, `blueprint`). |
| Create | `crates/streamctl/src/config.rs` | Multi-context config store (`~/.config/streamctl/config.toml` with `0600` Unix mode enforcement, env overrides `STREAMCTL_SERVER`, `STREAMCTL_TOKEN`). |
| Create | `crates/streamctl/src/loader.rs` | Recursive file/directory/stdin (`-f -`) loader, multi-doc `---` YAML splitter, `${VAR}` strict env interpolation, secret masking, and topological ordering. |
| Create | `crates/streamctl/src/client.rs` | Typed async HTTP client targeting `/v1/admin/*`, `/v1/storage/*`, `/v1/audit/*`, `/healthz*`, cleanly mapping `ApiError` responses to human & exit-code messages. |
| Create | `crates/streamctl/tests/cli_integration.rs` | End-to-end integration tests spinning up real `build_router` on ephemeral TCP port + testing full CLI command matrix. |
| Modify | `Dockerfile` | Optional CLI inclusion in `control-plane` / export stage for `docker cp` / release artifacts. |

---

## Command Matrix (`streamctl`)

```text
streamctl login --server <url> [--token <admin-or-oidc>] [--context <name>]
streamctl context list | use <name> | current | delete <name>

streamctl get overview [-o table|json]
streamctl get manifest [-o yaml|json]
streamctl get storage [-o table|yaml|json]
streamctl get revisions
streamctl get jobs [--status queued|running|failed|completed] [--limit 50]

streamctl diff -f <file|dir|-> [-R] [--exit-code]
streamctl apply -f <file|dir|-> [-R] [--prune] [--yes]
streamctl rollback <version> [--yes]

streamctl storage test <id>
streamctl storage verify-playback <id> [--origin <url>]
streamctl jobs watch [<job-id>]
streamctl jobs retry <job-id>
streamctl jobs cancel <job-id>
streamctl audit [--limit 50]

streamctl blueprint <env|docker-compose|k8s-scaledjob|ecs-fargate|systemd> [-o file]
```

---

## Bite-Sized Implementation Tasks

### Task 1: Workspace Crate, Multi-Context Config & Auth (`login` / `context`)
* **Steps:**
  1. Write failing unit tests in `crates/streamctl/src/config.rs` checking config round-trip, `0600` file permissions on Unix, unknown context error, and `STREAMCTL_TOKEN` env precedence.
  2. Implement `ClientConfig`, `ContextEntry`, and `login` command verifying live connectivity (`GET /healthz` + `GET /v1/admin/overview` auth check) before saving a context.
  3. Verify tests pass.

### Task 2: Recursive Manifest Loader, `${ENV_VAR}` Interpolation & Secret Guard
* **Steps:**
  1. Write failing unit tests for `load_manifest_inputs`:
     * Single YAML, multi-doc `---` YAML, directory walk (`-R`), stdin (`-`).
     * Strict failure on missing `${UNDEFINED_SECRET}`.
     * Escaped literal `$${LITERAL}` preservation.
     * Topological sorting (`StorageProfile` -> `RuntimePolicy` -> `DispatchPolicy` -> `DeploymentManifest`).
  2. Implement `crates/streamctl/src/loader.rs`.
  3. Verify tests pass.

### Task 3: `diff`, `apply`, `rollback`, `get`, `storage`, `jobs`, `audit`, `blueprint`
* **Steps:**
  1. Write end-to-end CLI tests in `crates/streamctl/tests/cli_integration.rs` against an in-process Axum test server (`127.0.0.1:0`):
     * `login` + `get overview` + `get storage`.
     * `diff -f dir/ -R` -> exits non-zero when drift exists with `--exit-code`, never prints plaintext secret keys.
     * `apply -f dir/ -R` -> updates profiles + policies + prints revision & diff.
     * `rollback 1` -> confirms active revision and live storage reverted.
     * `storage verify-playback` & `blueprint k8s-scaledjob` output validation.
  2. Implement `client.rs` and command handlers cleanly in `crates/streamctl/src/`.
  3. Run full test suite & verify pass.

---

## Testing & Verification Plan
* **Unit Tests:** YAML stream loading, symlink/depth safety, env var failure paths, file permissions.
* **E2E Integration Tests:** Real HTTP client <-> Axum server with `assert_cmd` / library harness testing exit codes (`0` clean, `1` error, `2` diff drift), JSON output parsing (`serde_json`), and failed auth handling (`401`/`403`).

## Senior Audit & Review Checklist
- [ ] `streamctl diff` and verbose output **never** echo resolved `${ENV_VAR}` credentials.
- [ ] Context file created with `0o600` permissions on macOS/Linux.
- [ ] Applying invalid doc in multi-file directory fails before any live mutation occurs.
- [ ] `cargo fmt`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test -p streamctl` pass cleanly.
