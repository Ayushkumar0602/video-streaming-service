#!/usr/bin/env python3
"""Verify parity between implemented Axum routes, config/manifest features, and documentation.

Standard-library only. Designed for local verification and CI enforcement.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
import re
import sys


REPO_ROOT = Path(__file__).resolve().parent.parent

AXUM_ROUTE_FILES = [
    "crates/stream-api/src/routes/mod.rs",
    "crates/stream-api/src/routes/admin_ops.rs",
    "crates/stream-api/src/routes/auth_admin.rs",
    "crates/stream-api/src/routes/manifest.rs",
    "crates/stream-api/src/routes/storage.rs",
    "crates/stream-api/src/routes/uploads.rs",
    "crates/stream-api/src/routes/videos.rs",
    "crates/stream-api/src/routes/internal_workers.rs",
    "crates/stream-playback-api/src/routes.rs",
]

# Regex matching `.route("/path", handler...)` across single or multi-line Rust calls.
ROUTE_CALL_RE = re.compile(
    r'\.route\(\s*"([^"]+)"\s*,\s*([^;)]+(?:\([^)]*\)[^;)]*)*)\)',
    re.MULTILINE | re.DOTALL,
)

# Extracts path-like tokens starting with `/` from Markdown docs.
DOC_PATH_RE = re.compile(r"(?<![A-Za-z0-9_])(/[A-Za-z0-9_{}.*:/-]+)")

FORBIDDEN_OVERCLAIMS = [
    re.compile(r"\bthree supported upload flows\b", re.IGNORECASE),
    re.compile(r"\bthree upload flows\b", re.IGNORECASE),
    re.compile(r"\bevery\s+(?:http\s+)?(?:route|endpoint|setting|config(?:uration)?\s+knob)\b", re.IGNORECASE),
]


@dataclass(frozen=True)
class ExtractedRoute:
    source_file: str
    raw_path: str
    normalized_path: str


def strip_rust_comments_and_tests(source: str) -> str:
    """Remove `#[cfg(test)]` trailing module and Rust comments while preserving line structure."""
    cfg_test_match = re.search(r"^\s*#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]", source, re.MULTILINE)
    if cfg_test_match:
        source = source[: cfg_test_match.start()]

    out: list[str] = []
    i = 0
    n = len(source)
    in_string = False
    in_line_comment = False
    block_comment_depth = 0

    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""

        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                out.append(ch)
            i += 1
            continue

        if block_comment_depth > 0:
            if ch == "/" and nxt == "*":
                block_comment_depth += 1
                i += 2
                continue
            if ch == "*" and nxt == "/":
                block_comment_depth -= 1
                i += 2
                continue
            if ch == "\n":
                out.append(ch)
            i += 1
            continue

        if in_string:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(source[i + 1])
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue

        if ch == "/" and nxt == "/":
            in_line_comment = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            block_comment_depth = 1
            i += 2
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
            continue

        out.append(ch)
        i += 1

    return "".join(out)


def normalize_route_path(path: str) -> str:
    """Normalize Axum `{param}` / `:param` and wildcard `{*key}` / `*key` segments."""
    cleaned = path.strip().rstrip(".,;:")
    if cleaned != "/" and cleaned.endswith("/"):
        cleaned = cleaned.rstrip("/")
    parts = cleaned.split("/")
    norm_parts: list[str] = []
    for part in parts:
        if (part.startswith("{*") and part.endswith("}")) or (
            part.startswith("*") and len(part) > 1
        ):
            norm_parts.append("{*}")
        elif (part.startswith("{") and part.endswith("}")) or (
            part.startswith(":") and len(part) > 1
        ):
            norm_parts.append("{}")
        else:
            norm_parts.append(part)
    return "/".join(norm_parts) or "/"


def extract_axum_routes(source: str, source_file: str = "<memory>") -> list[ExtractedRoute]:
    """Extract concrete production Axum `.route(...)` definitions from a Rust file."""
    cleaned = strip_rust_comments_and_tests(source)
    routes: list[ExtractedRoute] = []
    for match in ROUTE_CALL_RE.finditer(cleaned):
        raw_path = match.group(1)
        handler_expr = match.group(2)
        if "not_found_handler" in handler_expr:
            continue
        if "Redirect::temporary" in handler_expr and raw_path == "/":
            # Admin-only redirect from `/` -> `/admin/`; not an API endpoint.
            continue
        routes.append(
            ExtractedRoute(
                source_file=source_file,
                raw_path=raw_path,
                normalized_path=normalize_route_path(raw_path),
            )
        )
    return routes


def collect_documented_paths(usage_docs_dir: Path) -> set[str]:
    """Collect normalized path tokens documented in `usage-docs/*.md`."""
    documented: set[str] = set()
    for md_file in sorted(usage_docs_dir.glob("*.md")):
        text = md_file.read_text(encoding="utf-8")
        for match in DOC_PATH_RE.finditer(text):
            candidate = match.group(1)
            # Strip trailing punctuation or query string / fragment.
            candidate = candidate.split("?", 1)[0].split("#", 1)[0]
            candidate = candidate.rstrip(".,;:)`\"'")
            if not candidate or candidate == "/":
                continue
            documented.add(normalize_route_path(candidate))
    return documented


def check_axum_route_parity(repo_root: Path) -> list[str]:
    errors: list[str] = []
    usage_docs_dir = repo_root / "usage-docs"
    if not usage_docs_dir.is_dir():
        return [f"missing usage-docs directory at {usage_docs_dir}"]

    documented = collect_documented_paths(usage_docs_dir)
    extracted: list[ExtractedRoute] = []
    for rel_path in AXUM_ROUTE_FILES:
        file_path = repo_root / rel_path
        if not file_path.is_file():
            errors.append(f"expected Axum route file missing: {rel_path}")
            continue
        extracted.extend(
            extract_axum_routes(file_path.read_text(encoding="utf-8"), source_file=rel_path)
        )

    seen_norm: set[str] = set()
    for route in extracted:
        if route.normalized_path in seen_norm:
            continue
        seen_norm.add(route.normalized_path)
        if route.normalized_path not in documented:
            errors.append(
                f"undocumented Axum route: {route.raw_path} (from {route.source_file}, normalized {route.normalized_path})"
            )
    return errors


def check_usage_docs_feature_parity(repo_root: Path) -> list[str]:
    errors: list[str] = []

    def require_terms(rel_path: str, terms: list[str]) -> None:
        path = repo_root / rel_path
        if not path.is_file():
            errors.append(f"missing doc file: {rel_path}")
            return
        text = path.read_text(encoding="utf-8")
        for term in terms:
            if term not in text:
                errors.append(f"{rel_path}: missing required feature/config documentation term `{term}`")

    # Root README
    require_terms(
        "README.md",
        [
            "usage-docs/README.md",
            "stream-control-plane",
            "stream-playback",
            "stream-worker",
            "PostgreSQL",
            "SQLite",
        ],
    )

    # Usage index
    require_terms(
        "usage-docs/README.md",
        [
            "scripts/verify_docs_parity.py",
            "08-custom-worker-plane-and-three-plane-architecture.md",
        ],
    )

    # 01: Config, KMS, Queue, Playback burst limiter, 4-target Docker, Plan 4 transcoder knobs
    require_terms(
        "usage-docs/01-configuration-and-deployment.md",
        [
            "[kms]",
            "vault_transit",
            "aws_kms_http",
            "[queue]",
            "redis_streams",
            "http_bridge",
            "streams_rate_limit_rps",
            "streams_rate_limit_burst",
            "max_fps",
            "distributed_chunking",
            "distributed_split_min_secs",
            "slow",
            "slower",
            "veryslow",
            "p1",
            "p7",
            "docker-compose.production.yml",
            "--healthcheck",
            "10001:10001",
            "read_only",
            "control-plane",
            "playback",
            "worker",
            "all-in-one",
        ],
    )

    # 02: Four upload flows + progress endpoint
    require_terms(
        "usage-docs/02-upload-and-ingest-api.md",
        [
            "Four Supported Upload Flows",
            "/v1/uploads/{upload_id}/progress",
        ],
    )

    # 04: Per-tenant quotas
    require_terms(
        "usage-docs/04-auth-rbac-and-multi-tenancy.md",
        [
            "/v1/admin/quotas",
            "max_video_duration_secs",
            "max_source_pixels",
        ],
    )

    # 06: v1alpha2 manifests, TenantQuota, PlaybackPlane, DistributedTranscode, 3-plane blueprints
    require_terms(
        "usage-docs/06-declarative-manifests-and-streamctl.md",
        [
            "streamstudio.io/v1alpha2",
            "TenantQuota",
            "playback_plane",
            "cookie_enabled",
            "suppress_unsigned_direct_urls",
            "auth_mode",
            "distributed_transcode",
            "three-plane-ecs",
            "three-plane-eks",
            "three-plane-compose",
            "external-custom-worker",
            "--playback-image",
        ],
    )

    # 07: Admin UI upgrades, Studio JWT countdown banner, benchmark_transcode.py
    require_terms(
        "usage-docs/07-operations-workers-ui-and-production-test-runbook.md",
        [
            "scripts/benchmark_transcode.py",
            "/v1/admin/quotas",
            "/v1/admin/workers",
            "/v1/admin/uploads",
            "/v1/admin/videos",
            "/v1/admin/deletions",
            "/v1/admin/webhooks/outbox",
            "JWT",
        ],
    )

    # 08: Distributed GOP chunking + CUDA/QSV/VAAPI zero-copy + presign-downloads/fanout/chunk-complete
    require_terms(
        "usage-docs/08-custom-worker-plane-and-three-plane-architecture.md",
        [
            "presign-downloads",
            "fanout",
            "chunk-complete",
            "scale_cuda",
            "scale_qsv",
            "scale_vaapi",
        ],
    )

    return errors


def check_banners_and_overclaims(repo_root: Path) -> list[str]:
    errors: list[str] = []

    # 1. Overclaim scan across README.md, usage-docs/*.md, and tracked top-level docs/*.md
    scan_files = [repo_root / "README.md"] + sorted((repo_root / "usage-docs").glob("*.md"))
    docs_dir = repo_root / "docs"
    for md in sorted(docs_dir.glob("*.md")):
        scan_files.append(md)

    for path in scan_files:
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        rel = path.relative_to(repo_root)
        for pattern in FORBIDDEN_OVERCLAIMS:
            match = pattern.search(text)
            if match:
                errors.append(f"{rel}: contains forbidden overclaim/contradiction `{match.group(0)}`")

    # 2. Historical audit banners on every file in docs/audit/ + docs/external-client-architecture-audit.md
    audit_files = sorted((docs_dir / "audit").glob("*.md")) + [
        docs_dir / "external-client-architecture-audit.md"
    ]
    for path in audit_files:
        if not path.is_file():
            errors.append(f"missing expected audit doc: {path.relative_to(repo_root)}")
            continue
        head = "\n".join(path.read_text(encoding="utf-8").splitlines()[:25])
        rel = path.relative_to(repo_root)
        if "HISTORICAL AUDIT" not in head or "SUPERSEDED" not in head:
            errors.append(f"{rel}: missing `HISTORICAL AUDIT — SUPERSEDED` status banner in top 25 lines")
        if "usage-docs/README.md" not in head:
            errors.append(f"{rel}: status banner must link `usage-docs/README.md`")

    # 3. Sizing & deployment recipes banners + illustrative estimate tags + benchmark_transcode.py
    for rel_path, expected_keywords in [
        (
            "docs/system-guide-and-sizing.md",
            ["HISTORICAL", "illustrative", "scripts/benchmark_transcode.py", "usage-docs/README.md"],
        ),
        (
            "docs/DEPLOYMENT_RECIPES.md",
            ["HISTORICAL", "illustrative", "scripts/benchmark_transcode.py", "usage-docs/README.md"],
        ),
    ]:
        path = repo_root / rel_path
        if not path.is_file():
            errors.append(f"missing doc file: {rel_path}")
            continue
        lines = path.read_text(encoding="utf-8").splitlines()
        head = "\n".join(lines[:30])
        full = "\n".join(lines)
        for kw in expected_keywords:
            haystack = head if kw in ("HISTORICAL", "usage-docs/README.md") else full
            if kw.lower() not in haystack.lower():
                errors.append(f"{rel_path}: missing required banner/reference `{kw}`")

    return errors


def run_self_test() -> int:
    sample_rust = """
    pub fn routes() -> Router<AppState> {
        Router::new()
            .route("/healthz", get(healthz))
            .route(
                "/v1/uploads/{upload_id}/parts",
                post(presign_upload_parts),
            )
            .route("/v1/admin/quotas/:tenant_id", get(get_q).put(put_q))
            .route("/v1/internal/workers/jobs/{job_id}/object/{*key}", get(dl).put(ul))
            .route("/admin/{*path}", any(not_found_handler))
            // .route("/v1/commented/out", get(fake))
    }

    #[cfg(test)]
    mod tests {
        fn test_router() {
            Router::new().route("/v1/test-only-route", get(ok));
        }
    }
    """
    extracted = extract_axum_routes(sample_rust, "sample.rs")
    norms = {r.normalized_path for r in extracted}
    expected = {
        "/healthz",
        "/v1/uploads/{}/parts",
        "/v1/admin/quotas/{}",
        "/v1/internal/workers/jobs/{}/object/{*}",
    }
    assert norms == expected, f"self-test mismatch: got {norms}, expected {expected}"
    assert normalize_route_path("/streams/{id}/master.m3u8/") == "/streams/{}/master.m3u8"
    assert normalize_route_path("/streams/:id/*rest") == "/streams/{}/{*}"
    print("verify_docs_parity.py --self-test: OK")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify docs parity against Axum routes and Plan 3-5 features.")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit tests for route extraction.")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT, help="Repository root path.")
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()

    errors: list[str] = []
    errors.extend(check_axum_route_parity(args.repo_root))
    errors.extend(check_usage_docs_feature_parity(args.repo_root))
    errors.extend(check_banners_and_overclaims(args.repo_root))

    if errors:
        print(f"Documentation parity check FAILED ({len(errors)} issue(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print("Documentation parity check PASSED (all Axum routes, Plan 3-5 features, and status banners verified).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
