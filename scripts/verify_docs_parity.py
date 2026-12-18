#!/usr/bin/env python3
"""Verify parity between implemented Axum routes, config/manifest features, markdown links, and docs.

Standard-library only. Designed for local verification and CI enforcement.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
import re
import sys
import tempfile


REPO_ROOT = Path(__file__).resolve().parent.parent

# Extracts path-like tokens starting with `/` from Markdown docs.
DOC_PATH_RE = re.compile(r"(?<![A-Za-z0-9_])(/[A-Za-z0-9_{}.*:/-]+)")

FORBIDDEN_OVERCLAIMS = [
    re.compile(r"\bthree supported upload flows\b", re.IGNORECASE),
    re.compile(r"\bthree upload flows\b", re.IGNORECASE),
    re.compile(r"\bevery\s+(?:http\s+)?(?:route|endpoint|setting|config(?:uration)?\s+knob)\b", re.IGNORECASE),
]

CFG_TEST_RE = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")
RAW_STRING_OPEN_RE = re.compile(r'(?:[bc])?r(#*)"')
CHAR_LITERAL_RE = re.compile(r"(?:b)?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F_]+\}|[^\n])|[^'\\\n])'")
MARKDOWN_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)\n]+)\)")
FENCE_OPEN_RE = re.compile(r"^[ \t]{0,3}(`{3,}|~{3,})")


@dataclass(frozen=True)
class ExtractedRoute:
    source_file: str
    raw_path: str
    normalized_path: str


def discover_axum_route_files(repo_root: Path) -> list[Path]:
    """Dynamically discover Rust route files across control-plane and playback crates."""
    control_routes_dir = repo_root / "crates" / "stream-api" / "src" / "routes"
    playback_routes_file = repo_root / "crates" / "stream-playback-api" / "src" / "routes.rs"
    playback_routes_dir = repo_root / "crates" / "stream-playback-api" / "src" / "routes"
    files = sorted(control_routes_dir.rglob("*.rs")) if control_routes_dir.is_dir() else []
    if playback_routes_dir.is_dir():
        files.extend(sorted(playback_routes_dir.rglob("*.rs")))
    elif playback_routes_file.is_file():
        files.append(playback_routes_file)
    return files


def _is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def _skip_rust_comment_or_literal(source: str, i: int) -> tuple[int, str | None] | None:
    """If `source[i:]` starts a Rust comment, string, raw string, or char literal, skip it.

    Returns `(next_index, string_value_if_str_literal)` or `None` if `source[i]` is normal code.
    """
    n = len(source)
    ch = source[i]
    nxt = source[i + 1] if i + 1 < n else ""

    # Line comment `// ...`
    if ch == "/" and nxt == "/":
        nl = source.find("\n", i + 2)
        return (n if nl == -1 else nl + 1), None

    # Nested block comment `/* ... /* ... */ ... */`
    if ch == "/" and nxt == "*":
        depth = 1
        j = i + 2
        while j < n and depth > 0:
            if source[j] == "/" and j + 1 < n and source[j + 1] == "*":
                depth += 1
                j += 2
            elif source[j] == "*" and j + 1 < n and source[j + 1] == "/":
                depth -= 1
                j += 2
            else:
                j += 1
        return j, None

    # Raw string literal: `r"..."`, `r#"..."#`, `br#"..."#`, `cr#"..."#`
    if (ch == "r" or (ch in ("b", "c") and nxt == "r")) and (
        i == 0 or not _is_ident_char(source[i - 1])
    ):
        raw_match = RAW_STRING_OPEN_RE.match(source, i)
        if raw_match:
            hashes = raw_match.group(1)
            closing = '"' + hashes
            start_inner = raw_match.end()
            end_inner = source.find(closing, start_inner)
            if end_inner == -1:
                return n, None
            literal_val = source[start_inner:end_inner] if ch == "r" else None
            return end_inner + len(closing), literal_val

    # Regular / byte / C string literal: `"..."`, `b"..."`, `c"..."`
    if ch == '"' or (
        ch in ("b", "c") and nxt == '"' and (i == 0 or not _is_ident_char(source[i - 1]))
    ):
        is_str = ch == '"'
        j = i + (1 if is_str else 2)
        chars: list[str] = []
        while j < n:
            c = source[j]
            if c == "\\" and j + 1 < n:
                if is_str:
                    chars.append(source[j + 1])
                j += 2
                continue
            if c == '"':
                return j + 1, ("".join(chars) if is_str else None)
            if is_str:
                chars.append(c)
            j += 1
        return n, None

    # Char / byte-char literal (`'('`, `')'`, `'"'`, `'\''`, `b'('`) without confusing lifetimes (`'a`)
    if ch == "'" or (ch == "b" and nxt == "'" and (i == 0 or not _is_ident_char(source[i - 1]))):
        char_match = CHAR_LITERAL_RE.match(source, i)
        if char_match:
            return char_match.end(), None

    return None


def iter_axum_route_calls(source: str) -> list[tuple[str, str]]:
    """Scan Rust source using a balanced-parenthesis scanner for `.route(path, handler)` calls.

    Properly ignores comments (`//`, nested `/* */`), string literals, raw strings (`r#"..."#`),
    char literals, and stops before `#[cfg(test)]`.
    """
    calls: list[tuple[str, str]] = []
    n = len(source)
    i = 0
    line_leading_ws = True

    while i < n:
        ch = source[i]

        if ch == "\n":
            line_leading_ws = True
            i += 1
            continue

        # Stop before trailing `#[cfg(test)]` module at line start (outside comments/strings).
        if line_leading_ws and ch == "#" and CFG_TEST_RE.match(source, i):
            break

        skipped = _skip_rust_comment_or_literal(source, i)
        if skipped is not None:
            next_i, _ = skipped
            line_leading_ws = next_i > 0 and source[next_i - 1] == "\n"
            i = next_i
            continue

        if ch not in (" ", "\t", "\r"):
            line_leading_ws = False

        if source.startswith(".route", i):
            k = i + 6
            while k < n and source[k] in (" ", "\t", "\r", "\n"):
                k += 1
            if k < n and source[k] == "(":
                depth = 1
                j = k + 1
                first_arg: str | None = None
                seen_top_comma = False
                handler_code: list[str] = []

                while j < n and depth > 0:
                    inner_skipped = _skip_rust_comment_or_literal(source, j)
                    if inner_skipped is not None:
                        next_j, literal_val = inner_skipped
                        if (
                            depth == 1
                            and not seen_top_comma
                            and first_arg is None
                            and literal_val is not None
                        ):
                            first_arg = literal_val
                        if seen_top_comma:
                            handler_code.append(" ")
                        j = next_j
                        continue

                    c = source[j]
                    if c == "(":
                        depth += 1
                        if seen_top_comma:
                            handler_code.append(c)
                    elif c == ")":
                        depth -= 1
                        if depth == 0:
                            j += 1
                            break
                        if seen_top_comma:
                            handler_code.append(c)
                    elif c == "," and depth == 1 and not seen_top_comma:
                        seen_top_comma = True
                    else:
                        if seen_top_comma:
                            handler_code.append(c)
                    j += 1

                if depth == 0 and first_arg is not None and seen_top_comma and first_arg.startswith("/"):
                    calls.append((first_arg, "".join(handler_code)))
                i = j
                line_leading_ws = i > 0 and source[i - 1] == "\n"
                continue

        i += 1

    return calls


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
    routes: list[ExtractedRoute] = []
    for raw_path, handler_expr in iter_axum_route_calls(source):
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

    control_routes_dir = repo_root / "crates" / "stream-api" / "src" / "routes"
    playback_routes_file = repo_root / "crates" / "stream-playback-api" / "src" / "routes.rs"
    playback_routes_dir = repo_root / "crates" / "stream-playback-api" / "src" / "routes"
    if not control_routes_dir.is_dir():
        return [f"missing control-plane routes directory: {control_routes_dir}"]
    if not playback_routes_dir.is_dir() and not playback_routes_file.is_file():
        return [f"missing playback routes directory/file: {playback_routes_dir} or {playback_routes_file}"]

    route_files = discover_axum_route_files(repo_root)
    if not route_files:
        return [f"no Rust route files discovered under {control_routes_dir}"]

    documented = collect_documented_paths(usage_docs_dir)
    extracted: list[ExtractedRoute] = []
    for file_path in route_files:
        rel_path = file_path.relative_to(repo_root).as_posix()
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
            "stream:transcode:jobs",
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
            "lease_token",
            "elapsed_ms",
            "defer_after_secs",
        ],
    )

    return errors


def _strip_markdown_code(text: str) -> str:
    """Strip fenced code blocks and inline code spans before scanning markdown links."""
    non_fenced_lines: list[str] = []
    fence_char: str | None = None
    fence_len = 0

    for line in text.splitlines():
        if fence_char is None:
            m = FENCE_OPEN_RE.match(line)
            if m:
                marker = m.group(1)
                fence_char = marker[0]
                fence_len = len(marker)
                continue
            non_fenced_lines.append(line)
        else:
            stripped = line.lstrip(" \t")
            if stripped.startswith(fence_char * fence_len) and stripped.strip(fence_char + " \t") == "":
                fence_char = None
                fence_len = 0

    joined = "\n".join(non_fenced_lines)
    # Remove inline backtick spans (handles multi-backtick spans too).
    return re.sub(r"(`+)([^`]|(?!(?<!`)\1(?!`)).)*?\1", "", joined, flags=re.DOTALL)


def _iter_doc_surface_files(repo_root: Path) -> list[Path]:
    files: list[Path] = []
    readme = repo_root / "README.md"
    if readme.is_file():
        files.append(readme)
    usage_dir = repo_root / "usage-docs"
    if usage_dir.is_dir():
        files.extend(sorted(usage_dir.glob("*.md")))
    docs_dir = repo_root / "docs"
    if docs_dir.is_dir():
        files.extend(sorted(docs_dir.glob("*.md")))
        audit_dir = docs_dir / "audit"
        if audit_dir.is_dir():
            files.extend(sorted(audit_dir.glob("*.md")))
    return files


def check_markdown_links(repo_root: Path) -> list[str]:
    """Ensure maintained markdown docs contain zero `file://` URLs and zero broken relative links."""
    errors: list[str] = []
    resolved_root = repo_root.resolve()

    for path in _iter_doc_surface_files(repo_root):
        rel = path.relative_to(repo_root).as_posix()
        text = path.read_text(encoding="utf-8")

        if "file://" in text.lower():
            errors.append(f"{rel}: contains forbidden local `file://` URL")

        prose = _strip_markdown_code(text)
        for match in MARKDOWN_LINK_RE.finditer(prose):
            raw_target = match.group(1).strip()
            if not raw_target:
                continue
            if raw_target.startswith("<") and ">" in raw_target:
                target = raw_target[1 : raw_target.index(">")].strip()
            else:
                target = raw_target.split()[0]

            lower = target.lower()
            if lower.startswith(("http://", "https://", "mailto:", "tel:", "#")):
                continue
            if lower.startswith("file://"):
                errors.append(f"{rel}: contains forbidden local `file://` link `{target}`")
                continue

            rel_path_str = target.split("#", 1)[0].split("?", 1)[0]
            if not rel_path_str:
                continue

            resolved_target = (path.parent / rel_path_str).resolve()
            if not resolved_target.is_relative_to(resolved_root):
                errors.append(f"{rel}: markdown link `{target}` escapes repository root")
                continue
            if not resolved_target.exists():
                errors.append(f"{rel}: broken relative markdown link `{target}`")

    return errors


def check_banners_and_overclaims(repo_root: Path) -> list[str]:
    errors: list[str] = []

    # 1. Overclaim scan across README.md, usage-docs/*.md, and any optional legacy docs/*.md
    scan_files = [repo_root / "README.md"] + sorted((repo_root / "usage-docs").glob("*.md"))
    docs_dir = repo_root / "docs"
    if docs_dir.is_dir():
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

    # 2. If legacy audit docs exist, require HISTORICAL — SUPERSEDED banners linking usage-docs/README.md
    if (docs_dir / "audit").is_dir():
        for path in sorted((docs_dir / "audit").glob("*.md")):
            head = "\n".join(path.read_text(encoding="utf-8").splitlines()[:25])
            rel = path.relative_to(repo_root)
            if "HISTORICAL AUDIT" not in head or "SUPERSEDED" not in head:
                errors.append(f"{rel}: missing `HISTORICAL AUDIT — SUPERSEDED` status banner in top 25 lines")
            if "usage-docs/README.md" not in head:
                errors.append(f"{rel}: status banner must link `usage-docs/README.md`")

    return errors


def check_container_hardening_parity(repo_root: Path) -> list[str]:
    """Verify Dockerfile targets and production compose manifests preserve non-root/hardened controls."""
    errors: list[str] = []
    dockerfile = repo_root / "Dockerfile"
    if dockerfile.is_file():
        df_text = dockerfile.read_text(encoding="utf-8")
        for target in ("AS control-plane", "AS playback", "AS worker", "AS all-in-one"):
            if target not in df_text:
                errors.append(f"Dockerfile: missing multi-stage target `{target}`")
        if "USER 10001:10001" not in df_text:
            errors.append("Dockerfile: missing non-root `USER 10001:10001`")

    prod_compose = repo_root / "docker-compose.production.yml"
    if prod_compose.is_file():
        pc_text = prod_compose.read_text(encoding="utf-8")
        for token in (
            "read_only: true",
            "no-new-privileges:true",
            "STREAM_SECURITY__HARDENED: \"true\"",
            "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS",
            "STREAM_TRANSCODER__RAW_STAGING_DIR",
        ):
            if token not in pc_text:
                errors.append(f"docker-compose.production.yml: missing hardened token `{token}`")

    dev_compose = repo_root / "docker-compose.yml"
    if dev_compose.is_file():
        dc_text = dev_compose.read_text(encoding="utf-8")
        if "STREAM_TRANSCODER__MAX_CONCURRENT_JOBS" not in dc_text:
            errors.append("docker-compose.yml: missing STREAM_TRANSCODER__MAX_CONCURRENT_JOBS concurrency cap")

    return errors


def run_self_test() -> int:
    sample_rust = r'''
    pub fn routes() -> Router<AppState> {
        Router::new()
            .route("/healthz", get(healthz))
            .route(
                "/v1/uploads/{upload_id}/parts",
                post(presign_upload_parts),
            )
            .route("/v1/admin/quotas/:tenant_id", get(get_q).put(put_q))
            .route(
                "/v1/internal/workers/jobs/{job_id}/object/{*key}",
                get(dl)
                    .put(ul)
                    .layer(DefaultBodyLimit::disable())
                    .layer(middleware::from_fn_with_state(
                        state.clone(),
                        |State(_st): State<AppState>, req: Request<Body>, next: Next| async move {
                            let _ignored = r#"fake .route("/v1/in-raw-string", get(x)); )"#;
                            let _paren_char = ')';
                            // comment with not_found_handler and )
                            let _tuple = (1, 2);
                            next.run(req).await;
                        },
                    )),
            )
            .route(
                "/metrics",
                get(
                    |State(st): State<WorkerHttpState>, headers: HeaderMap| async move {
                        match st.metrics {
                            Some(ref rec) => render_prometheus(rec.as_ref(), &headers),
                            None => StatusCode::NOT_FOUND.into_response(),
                        }
                    },
                ),
            )
            .route_layer(middleware::from_fn(trace_layer))
            .route("/admin/{*path}", any(not_found_handler))
            .route("/v1/internal/hidden", any(not_found_handler).layer(DefaultBodyLimit::disable()))
            // .route("/v1/commented/out", get(fake))
            /* nested /* .route("/v1/block-commented", get(fake)) */ comment */
    }

    #[cfg(test)]
    mod tests {
        fn test_router() {
            Router::new().route("/v1/test-only-route", get(ok));
        }
    }
    '''
    extracted = extract_axum_routes(sample_rust, "sample.rs")
    norms = {r.normalized_path for r in extracted}
    expected = {
        "/healthz",
        "/v1/uploads/{}/parts",
        "/v1/admin/quotas/{}",
        "/v1/internal/workers/jobs/{}/object/{*}",
        "/metrics",
    }
    assert norms == expected, f"self-test mismatch: got {norms}, expected {expected}"
    assert normalize_route_path("/streams/{id}/master.m3u8/") == "/streams/{}/master.m3u8"
    assert normalize_route_path("/streams/:id/*rest") == "/streams/{}/{*}"

    # Self-test markdown link and file:// validation
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "usage-docs").mkdir()
        (root / "docs" / "audit").mkdir(parents=True)
        (root / "target.txt").write_text("ok\n", encoding="utf-8")

        (root / "README.md").write_text(
            "[Target](./target.txt)\n[Web](https://example.com)\n",
            encoding="utf-8",
        )
        assert check_markdown_links(root) == [], "valid relative links should pass"

        (root / "docs" / "bad_file.md").write_text(
            "See [cfg](file:///tmp/config.rs)\n",
            encoding="utf-8",
        )
        file_errs = check_markdown_links(root)
        assert any("file://" in e for e in file_errs), f"expected file:// error, got {file_errs}"

        (root / "docs" / "bad_file.md").unlink()
        (root / "docs" / "audit" / "broken.md").write_text(
            "See [missing](../../does-not-exist.md)\n",
            encoding="utf-8",
        )
        broken_errs = check_markdown_links(root)
        assert any("broken relative markdown link" in e for e in broken_errs), (
            f"expected broken link error, got {broken_errs}"
        )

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
    errors.extend(check_markdown_links(args.repo_root))
    errors.extend(check_container_hardening_parity(args.repo_root))

    if errors:
        print(f"Documentation parity check FAILED ({len(errors)} issue(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(
        "Documentation parity check PASSED "
        "(all Axum routes, Plan 3-5 features, status banners, and markdown links verified)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
