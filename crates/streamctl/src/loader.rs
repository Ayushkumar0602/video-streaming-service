//! Recursive declarative manifest loader, `${ENV_VAR}` interpolation,
//! cross-file validation, topological sorting, and secret redaction guard.

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use stream_core::{parse_manifest_stream, validate_manifest_stream, ManifestResource};

use crate::error::{CliError, CliResult};

const MAX_DIR_DEPTH: usize = 32;
pub const MAX_MANIFEST_FILE_BYTES: u64 = 10 * 1024 * 1024;

/// Options controlling recursive loading, SSRF validation, and env allowlist policy.
#[derive(Debug, Clone, Default)]
pub struct ManifestLoadOptions {
    pub recursive: bool,
    pub allow_private_urls: bool,
    pub env_allowlist: Vec<String>,
    pub allow_secret_env: bool,
}

/// Loaded, validated, and topologically sorted manifest bundle ready for `diff` or `apply`.
#[derive(Clone, PartialEq, Eq)]
pub struct LoadedManifestBundle {
    pub source_files: Vec<String>,
    pub resources: Vec<ManifestResource>,
    pub warnings: Vec<String>,
}

impl fmt::Debug for LoadedManifestBundle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted: Vec<ManifestResource> = self
            .resources
            .iter()
            .map(ManifestResource::redacted)
            .collect();
        f.debug_struct("LoadedManifestBundle")
            .field("source_files", &self.source_files)
            .field("resources", &redacted)
            .field("warnings", &self.warnings)
            .finish()
    }
}

impl LoadedManifestBundle {
    /// Serializes resolved resources into a multi-document (`---`) YAML stream for API upload.
    ///
    /// Never print the output of this method to logs, stdout, or stderr.
    pub fn to_batch_yaml(&self) -> CliResult<String> {
        serialize_manifest_stream(self.resources.iter())
    }

    /// Serializes redacted resources into a multi-document (`---`) YAML stream for previews,
    /// `diff`, and `--verbose` diagnostics. Never contains plaintext secret values.
    pub fn to_redacted_batch_yaml(&self) -> CliResult<String> {
        let redacted: Vec<ManifestResource> = self
            .resources
            .iter()
            .map(ManifestResource::redacted)
            .collect();
        serialize_manifest_stream(redacted.iter())
    }
}

fn serialize_manifest_stream<'a>(
    resources: impl Iterator<Item = &'a ManifestResource>,
) -> CliResult<String> {
    let mut out = String::new();
    for resource in resources {
        let yaml = resource
            .to_yaml()
            .map_err(|err| CliError::Validation(format!("YAML serialization failed: {err}")))?;
        let body = yaml.strip_prefix("---\n").unwrap_or(&yaml);
        out.push_str("---\n");
        out.push_str(body);
        if !body.ends_with('\n') {
            out.push('\n');
        }
    }
    Ok(out)
}

/// Expands `${VAR_NAME}` placeholders and `$${LITERAL}` escapes in raw manifest text.
///
/// - `${VAR_NAME}` (`[A-Za-z_][A-Za-z0-9_]*`) is replaced in a single pass via `lookup`.
/// - `$${LITERAL}` emits `${LITERAL}` without consulting `lookup`.
/// - Missing or empty/whitespace-only values fail strictly with [`CliError::Validation`].
/// - Unclosed `${` or invalid placeholder names fail loudly as syntax errors.
/// - Non-placeholder `$` (e.g. `$foo`, `$$`, trailing `$`) is left untouched.
pub fn expand_env_vars<F>(raw: &str, lookup: F) -> CliResult<String>
where
    F: FnMut(&str) -> Option<String>,
{
    expand_env_vars_with_allowlist(raw, None, false, lookup, None)
}

fn is_sensitive_secret_env_name(name: &str) -> bool {
    let upper = name.trim().to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "STREAM_MASTER_KEY" | "STREAM_DATABASE_URL" | "STREAM_DATABASE__URL"
    ) || upper.contains("__")
        || upper.ends_with("_SECRET")
        || upper.ends_with("_TOKEN")
        || upper.ends_with("_PASSWORD")
}

fn is_env_var_allowed(name: &str, allowlist: &[String], allow_secret_env: bool) -> CliResult<()> {
    if is_sensitive_secret_env_name(name) {
        let explicitly_allowlisted = allowlist.iter().any(|allowed| allowed == name);
        if !(allow_secret_env && explicitly_allowlisted) {
            return Err(CliError::Validation(format!(
                "environment variable '{name}' is restricted as a sensitive secret/runtime variable; pass both `--allow-env {name}` and `--allow-secret-env` to permit it"
            )));
        }
        return Ok(());
    }
    if name.starts_with("STREAM_MANIFEST_")
        || name.starts_with("STREAM_PUBLIC_")
        || allowlist.iter().any(|allowed| allowed == name)
    {
        return Ok(());
    }
    Err(CliError::Validation(format!(
        "environment variable '{name}' is not allowlisted for manifest interpolation (only STREAM_MANIFEST_* and STREAM_PUBLIC_* variables are allowed by default; pass `--allow-env {name}` to permit it)"
    )))
}

fn percent_encode_ascii_component(input: &str) -> String {
    let mut encoded = String::with_capacity(input.len() * 3);
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            encoded.push(b as char);
        } else {
            encoded.push_str(&format!("%{b:02X}"));
        }
    }
    encoded
}

fn redact_secrets_in_str(text: &str, resolved: &[(String, String)]) -> String {
    let mut out = text.to_string();
    for (name, val) in resolved {
        if !val.is_empty() && (val.len() >= 3 || is_sensitive_secret_env_name(name)) {
            let marker = format!("[REDACTED:{name}]");
            out = out.replace(val, &marker);
            let encoded = percent_encode_ascii_component(val);
            if encoded != *val {
                out = out.replace(&encoded, &marker);
                let lower_encoded = encoded.to_ascii_lowercase();
                if lower_encoded != encoded {
                    out = out.replace(&lower_encoded, &marker);
                }
            }
        }
    }
    out
}

fn expand_env_vars_with_allowlist<F>(
    raw: &str,
    allowlist: Option<&[String]>,
    allow_secret_env: bool,
    mut lookup: F,
    mut resolved_out: Option<&mut Vec<(String, String)>>,
) -> CliResult<String>
where
    F: FnMut(&str) -> Option<String>,
{
    let mut out = String::with_capacity(raw.len());
    let mut cursor = 0;

    while let Some(rel_dollar) = raw[cursor..].find('$') {
        let dollar_pos = cursor + rel_dollar;
        out.push_str(&raw[cursor..dollar_pos]);
        let rest = &raw[dollar_pos..];

        if rest.starts_with("$${") {
            out.push_str("${");
            cursor = dollar_pos + 3;
            continue;
        }

        if let Some(after_open) = rest.strip_prefix("${") {
            let Some(close_rel) = after_open.find('}') else {
                return Err(CliError::Validation(format!(
                    "unclosed environment variable placeholder near '${{{}'",
                    placeholder_snippet(after_open)
                )));
            };

            let name = &after_open[..close_rel];
            if name.is_empty() {
                return Err(CliError::Validation(
                    "empty environment variable placeholder '${}'".to_string(),
                ));
            }
            if !is_valid_env_var_name(name) {
                if name.contains('\n') || name.contains('\r') || name.contains("${") {
                    return Err(CliError::Validation(format!(
                        "unclosed or malformed environment variable placeholder near '${{{}'",
                        placeholder_snippet(name)
                    )));
                }
                return Err(CliError::Validation(format!(
                    "invalid environment variable name '${{{name}}}' (expected [A-Za-z_][A-Za-z0-9_]*)"
                )));
            }

            if let Some(allowed) = allowlist {
                is_env_var_allowed(name, allowed, allow_secret_env)?;
            }

            let val = lookup(name).ok_or_else(|| {
                CliError::Validation(format!(
                    "missing required environment variable '{name}' referenced in manifest"
                ))
            })?;
            if val.trim().is_empty() {
                return Err(CliError::Validation(format!(
                    "environment variable '{name}' referenced in manifest is empty"
                )));
            }

            if let Some(ref mut resolved) = resolved_out {
                resolved.push((name.to_string(), val.clone()));
            }
            out.push_str(&val);
            cursor = dollar_pos + 2 + close_rel + 1;
            continue;
        }

        out.push('$');
        cursor = dollar_pos + 1;
    }

    out.push_str(&raw[cursor..]);
    Ok(out)
}

fn is_valid_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn placeholder_snippet(s: &str) -> String {
    let line = s.lines().next().unwrap_or("");
    let mut snippet: String = line.chars().take(24).collect();
    if line.chars().count() > 24 || s.contains('\n') {
        snippet.push_str("...");
    }
    snippet
}

/// Loads, interpolates (from process environment), validates, and topologically sorts
/// manifest files, directories, and/or stdin (`-`).
pub fn load_manifest_inputs(
    inputs: &[PathBuf],
    recursive: bool,
    stdin_content: Option<&str>,
    allow_private_urls: bool,
) -> CliResult<LoadedManifestBundle> {
    load_manifest_inputs_with_options(
        inputs,
        &ManifestLoadOptions {
            recursive,
            allow_private_urls,
            env_allowlist: Vec::new(),
            allow_secret_env: false,
        },
        stdin_content,
        |key| std::env::var(key).ok(),
    )
}

#[derive(Debug, Clone)]
enum ManifestSource {
    Stdin,
    File(PathBuf),
}

struct SourceParseRecord {
    label: String,
    expanded: String,
    resource_count: usize,
}

/// Deterministic variant of [`load_manifest_inputs`] accepting an explicit env lookup closure.
pub fn load_manifest_inputs_with_env<F>(
    inputs: &[PathBuf],
    recursive: bool,
    stdin_content: Option<&str>,
    allow_private_urls: bool,
    lookup: F,
) -> CliResult<LoadedManifestBundle>
where
    F: FnMut(&str) -> Option<String>,
{
    load_manifest_inputs_with_options(
        inputs,
        &ManifestLoadOptions {
            recursive,
            allow_private_urls,
            env_allowlist: Vec::new(),
            allow_secret_env: false,
        },
        stdin_content,
        lookup,
    )
}

/// Full manifest loader enforcing AST-level `${VAR}` allowlist expansion, symlink root confinement,
/// file size limits, and secret redaction across parse/validation error messages.
pub fn load_manifest_inputs_with_options<F>(
    inputs: &[PathBuf],
    options: &ManifestLoadOptions,
    stdin_content: Option<&str>,
    mut lookup: F,
) -> CliResult<LoadedManifestBundle>
where
    F: FnMut(&str) -> Option<String>,
{
    let sources = collect_sources(inputs, options.recursive)?;

    let mut source_files = Vec::with_capacity(sources.len());
    let mut resources = Vec::new();
    let mut parse_records = Vec::with_capacity(sources.len());
    let mut resolved_secrets: Vec<(String, String)> = Vec::new();

    for source in sources {
        let (label, raw) = match source {
            ManifestSource::Stdin => {
                let content = stdin_content.ok_or_else(|| {
                    CliError::Validation(
                        "stdin input '-' was specified, but no stdin content was provided"
                            .to_string(),
                    )
                })?;
                if content.len() as u64 > MAX_MANIFEST_FILE_BYTES {
                    return Err(CliError::Validation(format!(
                        "<stdin>: manifest exceeds maximum allowed size of {} bytes",
                        MAX_MANIFEST_FILE_BYTES
                    )));
                }
                if content.trim().is_empty() {
                    return Err(CliError::Validation(
                        "<stdin>: manifest stream must not be empty".to_string(),
                    ));
                }
                ("<stdin>".to_string(), content.to_string())
            }
            ManifestSource::File(path) => {
                let label = path.display().to_string();
                let file = fs::File::open(&path).map_err(|err| {
                    CliError::Validation(format!("failed to open manifest '{label}': {err}"))
                })?;
                let meta = file.metadata().map_err(|err| {
                    CliError::Validation(format!("failed to stat manifest '{label}': {err}"))
                })?;
                if !meta.is_file() {
                    return Err(CliError::Validation(format!(
                        "manifest '{label}' is not a regular file"
                    )));
                }
                if meta.len() > MAX_MANIFEST_FILE_BYTES {
                    return Err(CliError::Validation(format!(
                        "manifest '{label}' exceeds maximum allowed size of {} bytes",
                        MAX_MANIFEST_FILE_BYTES
                    )));
                }
                let mut content = String::new();
                let mut limited = std::io::Read::take(file, MAX_MANIFEST_FILE_BYTES + 1);
                std::io::Read::read_to_string(&mut limited, &mut content).map_err(|err| {
                    CliError::Validation(format!("failed to read manifest '{label}': {err}"))
                })?;
                if content.len() as u64 > MAX_MANIFEST_FILE_BYTES {
                    return Err(CliError::Validation(format!(
                        "manifest '{label}' exceeds maximum allowed size of {} bytes",
                        MAX_MANIFEST_FILE_BYTES
                    )));
                }
                (label, content)
            }
        };

        let expanded = expand_yaml_stream_ast(
            &raw,
            &options.env_allowlist,
            options.allow_secret_env,
            &mut lookup,
            &mut resolved_secrets,
        )
        .map_err(|err| {
            let msg = redact_secrets_in_str(&strip_validation_prefix(&err), &resolved_secrets);
            CliError::Validation(format!("{label}: {msg}"))
        })?;

        let parsed = parse_manifest_stream(&expanded).map_err(|err| {
            let raw_err = redact_secrets_in_str(&err.to_string(), &resolved_secrets);
            let pe = attribute_parse_error(&label, &expanded, &raw_err);
            CliError::Validation(redact_secrets_in_str(
                &strip_validation_prefix(&pe),
                &resolved_secrets,
            ))
        })?;

        let count = parsed.len();
        source_files.push(label.clone());
        parse_records.push(SourceParseRecord {
            label,
            expanded,
            resource_count: count,
        });
        resources.extend(parsed);
    }

    let warnings =
        validate_manifest_stream(&resources, options.allow_private_urls).map_err(|err| {
            let ve = attribute_validation_error(
                &resources,
                &parse_records,
                options.allow_private_urls,
                &err.to_string(),
            );
            CliError::Validation(redact_secrets_in_str(
                &strip_validation_prefix(&ve),
                &resolved_secrets,
            ))
        })?;

    resources.sort_by_key(resource_apply_rank);

    Ok(LoadedManifestBundle {
        source_files,
        resources,
        warnings,
    })
}

const MAX_YAML_DEPTH: usize = 32;
const MAX_YAML_NODES: usize = 100_000;
fn is_yaml_block_scalar_header(line_without_comment: &str) -> bool {
    let trimmed = line_without_comment.trim_end();
    let Some((prefix, rest)) = trimmed.rsplit_once(|c| c == '|' || c == '>') else {
        return false;
    };
    let valid_prefix = prefix.is_empty()
        || prefix.ends_with(':')
        || prefix.ends_with('-')
        || prefix.ends_with(char::is_whitespace);
    if !valid_prefix {
        return false;
    }
    rest.trim()
        .chars()
        .all(|c| matches!(c, '+' | '-') || c.is_ascii_digit())
}

fn check_yaml_alias_bomb_budget(raw: &str) -> CliResult<()> {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut block_scalar_indent: Option<usize> = None;

    for raw_line in raw.lines() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let leading_spaces = line.chars().take_while(|c| *c == ' ').count();
        if let Some(min_indent) = block_scalar_indent {
            if line.trim().is_empty() || leading_spaces > min_indent {
                continue;
            }
            block_scalar_indent = None;
        }

        let mut in_comment = false;
        let mut prev_space_or_delim = true;
        let mut comment_start_byte: Option<usize> = None;
        let mut chars = line.char_indices().peekable();
        let line_started_quoted = in_single || in_double;

        while let Some((idx, c)) = chars.next() {
            if in_comment {
                continue;
            }
            if in_single {
                if c == '\'' {
                    if chars.peek().is_some_and(|(_, nc)| *nc == '\'') {
                        let _ = chars.next();
                    } else {
                        in_single = false;
                        prev_space_or_delim = false;
                    }
                }
                continue;
            }
            if in_double {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    in_double = false;
                    prev_space_or_delim = false;
                }
                continue;
            }
            if c == '#' && prev_space_or_delim {
                in_comment = true;
                comment_start_byte = Some(idx);
                continue;
            }
            if prev_space_or_delim && c == '\'' {
                in_single = true;
                continue;
            }
            if prev_space_or_delim && c == '"' {
                in_double = true;
                continue;
            }
            if prev_space_or_delim && (c == '&' || c == '*') {
                let next_is_anchor_or_alias_char = chars.peek().is_some_and(|(_, n)| {
                    !n.is_whitespace() && !matches!(n, '[' | ']' | '{' | '}' | ',')
                });
                if next_is_anchor_or_alias_char {
                    return Err(CliError::Validation(
                        "manifest YAML anchors and aliases are not permitted in declarative manifests"
                            .to_string(),
                    ));
                }
            }
            prev_space_or_delim = c.is_whitespace() || matches!(c, '[' | '{' | ',' | ':' | '-');
        }

        if in_double {
            escaped = false;
        }
        if !line_started_quoted && !in_single && !in_double {
            let uncommented = comment_start_byte.map_or(line, |i| &line[..i]);
            if is_yaml_block_scalar_header(uncommented) {
                block_scalar_indent = Some(leading_spaces);
            }
        }
    }
    Ok(())
}

fn expand_yaml_stream_ast<F>(
    raw: &str,
    allowlist: &[String],
    allow_secret_env: bool,
    lookup: &mut F,
    resolved_secrets: &mut Vec<(String, String)>,
) -> CliResult<String>
where
    F: FnMut(&str) -> Option<String>,
{
    let trimmed = raw.trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return Err(CliError::Validation(
            "manifest stream must not be empty".to_string(),
        ));
    }
    check_yaml_alias_bomb_budget(trimmed)?;

    let mut out = String::new();
    let mut non_null_docs = 0usize;
    let mut node_count = 0usize;
    for doc in serde_yaml::Deserializer::from_str(trimmed) {
        let value = serde_yaml::Value::deserialize(doc).map_err(|err| {
            CliError::Validation(format!("failed to parse manifest YAML/JSON stream: {err}"))
        })?;
        if value.is_null() {
            // Preserve null/empty document slots so parse and validation errors report
            // the original document index 1:1 with the caller's YAML stream.
            out.push_str("---\nnull\n");
            continue;
        }
        non_null_docs += 1;
        let expanded_val = expand_yaml_value_ast(
            value,
            allowlist,
            allow_secret_env,
            lookup,
            resolved_secrets,
            0,
            &mut node_count,
        )?;
        let rendered = serde_yaml::to_string(&expanded_val).map_err(|err| {
            CliError::Validation(format!("failed serializing manifest YAML: {err}"))
        })?;
        let body = rendered.strip_prefix("---\n").unwrap_or(&rendered);
        out.push_str("---\n");
        out.push_str(body);
        if !body.ends_with('\n') {
            out.push('\n');
        }
        if out.len() as u64 > MAX_MANIFEST_FILE_BYTES {
            return Err(CliError::Validation(format!(
                "expanded manifest exceeds maximum allowed size of {} bytes",
                MAX_MANIFEST_FILE_BYTES
            )));
        }
    }
    if non_null_docs == 0 {
        return Err(CliError::Validation(
            "manifest stream must contain at least one resource document".to_string(),
        ));
    }
    Ok(out)
}

fn expand_yaml_value_ast<F>(
    value: serde_yaml::Value,
    allowlist: &[String],
    allow_secret_env: bool,
    lookup: &mut F,
    resolved_secrets: &mut Vec<(String, String)>,
    depth: usize,
    node_count: &mut usize,
) -> CliResult<serde_yaml::Value>
where
    F: FnMut(&str) -> Option<String>,
{
    if depth > MAX_YAML_DEPTH {
        return Err(CliError::Validation(format!(
            "manifest YAML exceeds maximum nesting depth ({MAX_YAML_DEPTH})"
        )));
    }
    *node_count += 1;
    if *node_count > MAX_YAML_NODES {
        return Err(CliError::Validation(format!(
            "manifest YAML exceeds maximum node budget ({MAX_YAML_NODES})"
        )));
    }
    match value {
        serde_yaml::Value::String(s) => {
            let expanded = expand_env_vars_with_allowlist(
                &s,
                Some(allowlist),
                allow_secret_env,
                lookup,
                Some(resolved_secrets),
            )?;
            Ok(serde_yaml::Value::String(expanded))
        }
        serde_yaml::Value::Sequence(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(expand_yaml_value_ast(
                    item,
                    allowlist,
                    allow_secret_env,
                    lookup,
                    resolved_secrets,
                    depth + 1,
                    node_count,
                )?);
            }
            Ok(serde_yaml::Value::Sequence(out))
        }
        serde_yaml::Value::Mapping(map) => {
            let mut out = serde_yaml::Mapping::with_capacity(map.len());
            for (k, v) in map {
                if let serde_yaml::Value::String(ref ks) = k {
                    if ks.contains("${") {
                        return Err(CliError::Validation(
                            "manifest mapping keys must not contain environment variable placeholders"
                                .to_string(),
                        ));
                    }
                }
                let ev = expand_yaml_value_ast(
                    v,
                    allowlist,
                    allow_secret_env,
                    lookup,
                    resolved_secrets,
                    depth + 1,
                    node_count,
                )?;
                out.insert(k, ev);
            }
            Ok(serde_yaml::Value::Mapping(out))
        }
        serde_yaml::Value::Tagged(tagged) => {
            let ev = expand_yaml_value_ast(
                tagged.value,
                allowlist,
                allow_secret_env,
                lookup,
                resolved_secrets,
                depth + 1,
                node_count,
            )?;
            Ok(serde_yaml::Value::Tagged(Box::new(
                serde_yaml::value::TaggedValue {
                    tag: tagged.tag,
                    value: ev,
                },
            )))
        }
        other => Ok(other),
    }
}

fn strip_validation_prefix(err: &CliError) -> String {
    let msg = err.to_string();
    msg.strip_prefix("validation error: ")
        .unwrap_or(&msg)
        .to_string()
}

fn collect_sources(inputs: &[PathBuf], recursive: bool) -> CliResult<Vec<ManifestSource>> {
    if inputs.is_empty() {
        return Err(CliError::Validation(
            "at least one manifest input (`-f <path|dir|->`) is required".to_string(),
        ));
    }

    let mut sources = Vec::new();
    let mut seen_stdin = false;
    let mut seen_files: HashSet<PathBuf> = HashSet::new();

    for input in inputs {
        if input == Path::new("-") {
            if seen_stdin {
                return Err(CliError::Validation(
                    "stdin input '-' may only be specified once".to_string(),
                ));
            }
            seen_stdin = true;
            sources.push(ManifestSource::Stdin);
            continue;
        }

        let meta = fs::metadata(input).map_err(|err| {
            CliError::Validation(format!(
                "failed to access manifest path '{}': {err}",
                input.display()
            ))
        })?;

        if meta.is_dir() {
            let root_canonical = fs::canonicalize(input).map_err(|err| {
                CliError::Validation(format!(
                    "failed to resolve directory '{}': {err}",
                    input.display()
                ))
            })?;
            let mut ancestors = HashSet::new();
            let mut dir_files = Vec::new();
            walk_directory(
                input,
                &root_canonical,
                recursive,
                0,
                &mut ancestors,
                &mut dir_files,
            )?;
            if dir_files.is_empty() {
                return Err(CliError::Validation(format!(
                    "no manifest files (.yaml, .yml, .json) found in directory '{}'",
                    input.display()
                )));
            }
            for file in dir_files {
                let canonical = fs::canonicalize(&file).unwrap_or_else(|_| file.clone());
                if seen_files.insert(canonical) {
                    sources.push(ManifestSource::File(file));
                }
            }
        } else if meta.is_file() {
            let canonical = fs::canonicalize(input).unwrap_or_else(|_| input.clone());
            if seen_files.insert(canonical) {
                sources.push(ManifestSource::File(input.clone()));
            }
        } else {
            return Err(CliError::Validation(format!(
                "manifest path '{}' is neither a regular file nor a directory",
                input.display()
            )));
        }
    }

    if sources.is_empty() {
        return Err(CliError::Validation(
            "no manifest files found in provided inputs".to_string(),
        ));
    }

    Ok(sources)
}

fn walk_directory(
    dir: &Path,
    root_canonical: &Path,
    recursive: bool,
    depth: usize,
    ancestors: &mut HashSet<PathBuf>,
    out_files: &mut Vec<PathBuf>,
) -> CliResult<()> {
    if depth > MAX_DIR_DEPTH {
        return Err(CliError::Validation(format!(
            "manifest directory recursion exceeded max depth ({MAX_DIR_DEPTH}) at '{}'",
            dir.display()
        )));
    }

    let canonical = fs::canonicalize(dir).map_err(|err| {
        CliError::Validation(format!(
            "failed to resolve directory '{}': {err}",
            dir.display()
        ))
    })?;
    if !canonical.starts_with(root_canonical) {
        return Err(CliError::Validation(format!(
            "symlink directory '{}' escapes manifest root '{}'",
            dir.display(),
            root_canonical.display()
        )));
    }
    if !ancestors.insert(canonical.clone()) {
        return Err(CliError::Validation(format!(
            "cyclic directory symlink detected at '{}'",
            dir.display()
        )));
    }

    let mut entries = Vec::new();
    let read_dir = fs::read_dir(dir).map_err(|err| {
        CliError::Validation(format!(
            "failed to read directory '{}': {err}",
            dir.display()
        ))
    })?;
    for entry in read_dir {
        let entry = entry.map_err(|err| {
            CliError::Validation(format!(
                "failed to iterate directory '{}': {err}",
                dir.display()
            ))
        })?;
        entries.push(entry.path());
    }
    entries.sort_by(|a, b| a.file_name().cmp(&b.file_name()));

    for entry_path in entries {
        let sym_meta = fs::symlink_metadata(&entry_path).map_err(|err| {
            CliError::Validation(format!(
                "failed to inspect path '{}': {err}",
                entry_path.display()
            ))
        })?;
        if sym_meta.file_type().is_symlink() {
            let target = fs::canonicalize(&entry_path).map_err(|err| {
                CliError::Validation(format!(
                    "failed to resolve symlink '{}': {err}",
                    entry_path.display()
                ))
            })?;
            if !target.starts_with(root_canonical) {
                return Err(CliError::Validation(format!(
                    "symlink '{}' escapes manifest root '{}'",
                    entry_path.display(),
                    root_canonical.display()
                )));
            }
        }
        let meta = fs::metadata(&entry_path).map_err(|err| {
            CliError::Validation(format!(
                "failed to inspect path '{}' (broken or cyclic symlink?): {err}",
                entry_path.display()
            ))
        })?;

        if meta.is_dir() {
            if recursive {
                walk_directory(
                    &entry_path,
                    root_canonical,
                    recursive,
                    depth + 1,
                    ancestors,
                    out_files,
                )?;
            }
        } else if meta.is_file() && is_manifest_extension(&entry_path) {
            if meta.len() > MAX_MANIFEST_FILE_BYTES {
                return Err(CliError::Validation(format!(
                    "manifest '{}' exceeds maximum allowed size of {} bytes",
                    entry_path.display(),
                    MAX_MANIFEST_FILE_BYTES
                )));
            }
            out_files.push(entry_path);
        }
    }

    ancestors.remove(&canonical);
    Ok(())
}

fn is_manifest_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| matches!(ext.to_ascii_lowercase().as_str(), "yaml" | "yml" | "json"))
}

fn attribute_parse_error(label: &str, expanded: &str, primary_err: &str) -> CliError {
    let trimmed = expanded.trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return CliError::Validation(format!("{label}: {primary_err}"));
    }

    for (doc_idx, doc) in serde_yaml::Deserializer::from_str(trimmed).enumerate() {
        let value = match serde_yaml::Value::deserialize(doc) {
            Ok(v) => v,
            Err(err) => {
                return CliError::Validation(format!(
                    "{label} (document index {doc_idx}): failed to parse manifest YAML/JSON: {err}"
                ));
            }
        };

        match value {
            serde_yaml::Value::Null => continue,
            serde_yaml::Value::Sequence(items) => {
                for item in items {
                    if item.is_null() {
                        continue;
                    }
                    if let Err(err) = parse_single_value(&item) {
                        return CliError::Validation(format!(
                            "{label} (document index {doc_idx}): {err}"
                        ));
                    }
                }
            }
            other => {
                if let Err(err) = parse_single_value(&other) {
                    return CliError::Validation(format!(
                        "{label} (document index {doc_idx}): {err}"
                    ));
                }
            }
        }
    }

    CliError::Validation(format!("{label}: {primary_err}"))
}

fn parse_single_value(value: &serde_yaml::Value) -> Result<(), String> {
    let yaml = serde_yaml::to_string(value).map_err(|err| err.to_string())?;
    parse_manifest_stream(&yaml)
        .map(|_| ())
        .map_err(|err| err.to_string())
}

fn attribute_validation_error(
    resources: &[ManifestResource],
    records: &[SourceParseRecord],
    allow_private_urls: bool,
    primary_err: &str,
) -> CliError {
    let mut offset = 0;
    for record in records {
        let end = offset + record.resource_count;
        for (local_idx, resource) in resources[offset..end].iter().enumerate() {
            if let Err(err) =
                validate_manifest_stream(std::slice::from_ref(resource), allow_private_urls)
            {
                let doc_idx =
                    find_doc_index_for_resource(&record.expanded, local_idx).unwrap_or(local_idx);
                return CliError::Validation(format!(
                    "{} (document index {doc_idx}): {err}",
                    record.label
                ));
            }
        }
        offset = end;
    }

    CliError::Validation(primary_err.to_string())
}

fn find_doc_index_for_resource(expanded: &str, target_resource_idx: usize) -> Option<usize> {
    let trimmed = expanded.trim_start_matches('\u{feff}').trim();
    let mut resource_counter = 0usize;
    for (doc_idx, doc) in serde_yaml::Deserializer::from_str(trimmed).enumerate() {
        let value = serde_yaml::Value::deserialize(doc).ok()?;
        match value {
            serde_yaml::Value::Null => continue,
            serde_yaml::Value::Sequence(items) => {
                for item in items {
                    if item.is_null() {
                        continue;
                    }
                    if resource_counter == target_resource_idx {
                        return Some(doc_idx);
                    }
                    resource_counter += 1;
                }
            }
            _ => {
                if resource_counter == target_resource_idx {
                    return Some(doc_idx);
                }
                resource_counter += 1;
            }
        }
    }
    None
}

fn resource_apply_rank(resource: &ManifestResource) -> u8 {
    stream_core::resource_sort_rank(resource)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::fs;
    use tempfile::TempDir;

    fn env_lookup(vars: &[(&str, &str)]) -> impl FnMut(&str) -> Option<String> {
        let map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    fn write_file(path: &Path, content: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create parent dirs");
        }
        fs::write(path, content).expect("write test file");
    }

    #[test]
    fn expand_env_vars_interpolates_escapes_and_rejects_missing_empty_or_unclosed() {
        let raw =
            "key: ${R2_KEY}\nlit: $${LITERAL_DO_NOT_LOOKUP}\nplain: $foo\ntail: pa$$word\nend: $";
        let expanded = expand_env_vars(raw, env_lookup(&[("R2_KEY", "ak_test_123")])).unwrap();
        assert_eq!(
            expanded,
            "key: ak_test_123\nlit: ${LITERAL_DO_NOT_LOOKUP}\nplain: $foo\ntail: pa$$word\nend: $"
        );

        // Single-pass: env value containing `${OTHER}` must NOT be re-expanded.
        let single_pass = expand_env_vars(
            "val: ${A}",
            env_lookup(&[
                ("A", "${SHOULD_STAY_LITERAL}"),
                ("SHOULD_STAY_LITERAL", "boom"),
            ]),
        )
        .unwrap();
        assert_eq!(single_pass, "val: ${SHOULD_STAY_LITERAL}");

        // Missing env var fails strictly and names the variable.
        let err = expand_env_vars("secret: ${UNDEFINED_SECRET}", env_lookup(&[])).unwrap_err();
        assert!(
            err.to_string().contains("UNDEFINED_SECRET"),
            "missing env error should name variable: {err}"
        );

        // Empty or whitespace-only env var fails strictly.
        let err_empty = expand_env_vars(
            "secret: ${EMPTY_SECRET}",
            env_lookup(&[("EMPTY_SECRET", "   ")]),
        )
        .unwrap_err();
        assert!(
            err_empty.to_string().contains("EMPTY_SECRET"),
            "empty env error should name variable: {err_empty}"
        );

        // Unclosed `${` fails loudly as syntax error.
        assert!(expand_env_vars("secret: ${R2_SECRET", env_lookup(&[])).is_err());

        // Unclosed `${` spanning newline before another `${...}` fails loudly.
        assert!(expand_env_vars("a: ${R2_SECRET\nb: ${OK}", env_lookup(&[("OK", "1")])).is_err());

        // Invalid identifier / empty `${}` fails loudly.
        assert!(expand_env_vars("a: ${}", env_lookup(&[])).is_err());
        assert!(expand_env_vars("a: ${123_BAD}", env_lookup(&[])).is_err());
        assert!(expand_env_vars("a: ${BAD-NAME}", env_lookup(&[])).is_err());
    }

    #[test]
    fn load_manifest_inputs_supports_single_yaml_multidoc_and_json() {
        let dir = TempDir::new().expect("tempdir");

        let single_path = dir.path().join("storage.yaml");
        write_file(
            &single_path,
            r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-main
spec:
  id: r2_main
  provider: r2
  bucket: media-main
  endpoint: https://acct.r2.cloudflarestorage.com
  is_default_upload: true
  enabled: true
"#,
        );
        let single = load_manifest_inputs_with_env(
            std::slice::from_ref(&single_path),
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap();
        assert_eq!(single.resources.len(), 1);
        assert!(matches!(
            single.resources[0],
            ManifestResource::StorageProfile(_)
        ));

        let multi_path = dir.path().join("multi.yml");
        write_file(
            &multi_path,
            r#"---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-default
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["720p"]
    encryption_mode: none
---
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: dispatch-default
spec:
  topology: embedded
  worker_executor: embedded
  max_concurrent_jobs: 4
"#,
        );
        let multi = load_manifest_inputs_with_env(
            std::slice::from_ref(&multi_path),
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap();
        assert_eq!(multi.resources.len(), 2);

        let json_path = dir.path().join("deployment.json");
        write_file(
            &json_path,
            r#"{
  "api_version": "streamstudio.io/v1alpha1",
  "kind": "DeploymentManifest",
  "metadata": { "name": "core-box" },
  "spec": {
    "compute": {
      "topology": "embedded",
      "worker_executor": "embedded",
      "max_concurrent_jobs": 2
    }
  }
}"#,
        );
        let json_bundle = load_manifest_inputs_with_env(
            std::slice::from_ref(&json_path),
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap();
        assert_eq!(json_bundle.resources.len(), 1);
        assert!(matches!(
            json_bundle.resources[0],
            ManifestResource::Deployment(_)
        ));
    }

    #[test]
    fn load_manifest_inputs_directory_walk_respects_recursive_and_skips_non_manifests() {
        let dir = TempDir::new().expect("tempdir");
        write_file(&dir.path().join("README.md"), "# ignore me");
        write_file(&dir.path().join("notes.txt"), "ignore me too");
        write_file(
            &dir.path().join("01-storage.yaml"),
            r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-root
spec:
  id: r2_root
  provider: r2
  bucket: root-media
  endpoint: https://acct.r2.cloudflarestorage.com
  enabled: true
"#,
        );
        write_file(
            &dir.path().join("sub/02-runtime.yml"),
            r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: rt-sub
spec:
  auth_idp:
    mode: disabled
"#,
        );
        write_file(
            &dir.path().join("sub/nested/03-dispatch.json"),
            r#"{
  "api_version": "streamstudio.io/v1alpha1",
  "kind": "DispatchPolicy",
  "metadata": { "name": "dp-nested" },
  "spec": {
    "topology": "embedded",
    "worker_executor": "embedded",
    "max_concurrent_jobs": 2
  }
}"#,
        );

        let non_rec = load_manifest_inputs_with_env(
            &[dir.path().to_path_buf()],
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap();
        assert_eq!(non_rec.source_files.len(), 1);
        assert_eq!(non_rec.resources.len(), 1);
        assert!(non_rec.source_files[0].ends_with("01-storage.yaml"));

        let rec = load_manifest_inputs_with_env(
            &[dir.path().to_path_buf()],
            true,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap();
        assert_eq!(rec.source_files.len(), 3);
        assert_eq!(rec.resources.len(), 3);
        assert!(rec.source_files[0].ends_with("01-storage.yaml"));
        assert!(rec.source_files[1].ends_with("02-runtime.yml"));
        assert!(rec.source_files[2].ends_with("03-dispatch.json"));

        // Empty directory / zero manifest files fails cleanly.
        let empty_dir = TempDir::new().expect("empty tempdir");
        write_file(&empty_dir.path().join("README.md"), "not a manifest");
        assert!(load_manifest_inputs_with_env(
            &[empty_dir.path().to_path_buf()],
            true,
            None,
            false,
            env_lookup(&[]),
        )
        .is_err());

        // Empty `-f` input slice fails cleanly.
        assert!(load_manifest_inputs_with_env(&[], false, None, false, env_lookup(&[])).is_err());
    }

    #[test]
    fn load_manifest_inputs_supports_stdin_and_rejects_empty_or_duplicate_stdin() {
        let yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: from-stdin
spec:
  auth_idp:
    mode: api_key
"#;
        let bundle = load_manifest_inputs_with_env(
            &[PathBuf::from("-")],
            false,
            Some(yaml),
            false,
            env_lookup(&[]),
        )
        .unwrap();
        assert_eq!(bundle.resources.len(), 1);
        assert_eq!(bundle.resources[0].metadata().name, "from-stdin");

        // Empty stdin fails cleanly.
        assert!(load_manifest_inputs_with_env(
            &[PathBuf::from("-")],
            false,
            Some("   \n  "),
            false,
            env_lookup(&[]),
        )
        .is_err());

        // Missing stdin content fails cleanly.
        assert!(load_manifest_inputs_with_env(
            &[PathBuf::from("-")],
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .is_err());

        // Duplicate `-` fails cleanly.
        assert!(load_manifest_inputs_with_env(
            &[PathBuf::from("-"), PathBuf::from("-")],
            false,
            Some(yaml),
            false,
            env_lookup(&[]),
        )
        .is_err());
    }

    #[test]
    fn load_manifest_inputs_topologically_sorts_resources_stably() {
        let dir = TempDir::new().expect("tempdir");
        let f1 = dir.path().join("01-first.yaml");
        let f2 = dir.path().join("02-second.yaml");

        write_file(
            &f1,
            r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: core-box
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: sp-first
spec:
  id: sp_first
  provider: local
  enabled: true
"#,
        );
        write_file(
            &f2,
            r#"
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: dp-policy
spec:
  topology: embedded
  worker_executor: embedded
  max_concurrent_jobs: 4
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: rt-policy
spec:
  auth_idp:
    mode: disabled
---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: quota-global
spec:
  tenant_id: "*"
  max_active_jobs: 4
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: sp-second
spec:
  id: sp_second
  provider: r2
  bucket: b2
  endpoint: https://acct.r2.cloudflarestorage.com
  enabled: true
"#,
        );

        let bundle =
            load_manifest_inputs_with_env(&[f1, f2], false, None, false, env_lookup(&[])).unwrap();
        let kinds_and_names: Vec<(&str, &str)> = bundle
            .resources
            .iter()
            .map(|r| (r.kind(), r.metadata().name.as_str()))
            .collect();
        assert_eq!(
            kinds_and_names,
            vec![
                ("StorageProfile", "sp-first"),
                ("StorageProfile", "sp-second"),
                ("RuntimePolicy", "rt-policy"),
                ("DispatchPolicy", "dp-policy"),
                ("TenantQuota", "quota-global"),
                ("DeploymentManifest", "core-box"),
            ]
        );
    }

    #[test]
    fn load_manifest_inputs_reports_exact_file_path_and_document_index_on_error() {
        let dir = TempDir::new().expect("tempdir");
        let bad_file = dir.path().join("broken-stream.yaml");
        write_file(
            &bad_file,
            r#"---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: valid-doc-0
spec:
  auth_idp:
    mode: disabled
---
api_version: streamstudio.io/v1alpha1
kind: UnsupportedKind
metadata:
  name: bad-doc-1
"#,
        );

        let err = load_manifest_inputs_with_env(
            std::slice::from_ref(&bad_file),
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("broken-stream.yaml"),
            "error must include exact file path: {msg}"
        );
        assert!(
            msg.contains("document index 1"),
            "error must include failing document index 1: {msg}"
        );

        // Validation failure in doc index 1 (with leading empty doc at index 0 -> doc index 2).
        let bad_validation_file = dir.path().join("bad-validation.yaml");
        write_file(
            &bad_validation_file,
            r#"---
# empty doc 0
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: valid-doc-1
spec:
  auth_idp:
    mode: disabled
---
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: bad-doc-2
spec:
  worker_executor: bogus_executor
  max_concurrent_jobs: 2
"#,
        );
        let val_err = load_manifest_inputs_with_env(
            std::slice::from_ref(&bad_validation_file),
            false,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap_err()
        .to_string();
        assert!(val_err.contains("bad-validation.yaml"), "{val_err}");
        assert!(val_err.contains("document index 2"), "{val_err}");

        // Cross-file validation error (duplicate storage profile ID) fails loudly.
        let dup1 = dir.path().join("dup1.yaml");
        let dup2 = dir.path().join("dup2.yaml");
        let sp_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: dup
spec:
  id: same_id
  provider: local
  enabled: true
"#;
        write_file(&dup1, sp_yaml);
        write_file(&dup2, sp_yaml);
        assert!(
            load_manifest_inputs_with_env(&[dup1, dup2], false, None, false, env_lookup(&[]))
                .is_err()
        );
    }

    #[test]
    fn to_redacted_batch_yaml_scrubs_secrets_and_sets_canonical_secret_refs() {
        let dir = TempDir::new().expect("tempdir");
        let file = dir.path().join("secrets.yaml");
        write_file(
            &file,
            r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-prod
spec:
  id: r2_prod
  provider: r2
  bucket: prod-media
  endpoint: https://acct.r2.cloudflarestorage.com
  is_default_upload: true
  enabled: true
  access_key_id: ${R2_ACCESS_KEY}
  secret_access_key: ${R2_SECRET_KEY}
---
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: core-box
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  storage_profiles:
    - id: s3_backup
      provider: s3
      bucket: backup-media
      endpoint: https://s3.us-east-1.amazonaws.com
      enabled: true
      access_key_id: ${S3_ACCESS_KEY}
      secret_access_key: ${S3_SECRET_KEY}
"#,
        );

        let bundle = load_manifest_inputs_with_options(
            &[file],
            &ManifestLoadOptions {
                recursive: false,
                allow_private_urls: false,
                env_allowlist: vec![
                    "R2_ACCESS_KEY".to_string(),
                    "R2_SECRET_KEY".to_string(),
                    "S3_ACCESS_KEY".to_string(),
                    "S3_SECRET_KEY".to_string(),
                ],
                allow_secret_env: false,
            },
            None,
            env_lookup(&[
                ("R2_ACCESS_KEY", "AKIA_TOP_SECRET_KEY_VALUE"),
                ("R2_SECRET_KEY", "SUPER_SECRET_R2_CREDENTIAL_999"),
                ("S3_ACCESS_KEY", "AKIA_S3_BACKUP_KEY_888"),
                ("S3_SECRET_KEY", "S3_BACKUP_SECRET_PASSWORD_777"),
            ]),
        )
        .unwrap();

        let batch = bundle.to_batch_yaml().unwrap();
        assert!(batch.contains("AKIA_TOP_SECRET_KEY_VALUE"));
        assert!(batch.contains("SUPER_SECRET_R2_CREDENTIAL_999"));
        assert!(batch.contains("AKIA_S3_BACKUP_KEY_888"));
        assert!(batch.contains("S3_BACKUP_SECRET_PASSWORD_777"));
        let round_trip = parse_manifest_stream(&batch).unwrap();
        assert_eq!(round_trip.len(), 2);

        let redacted = bundle.to_redacted_batch_yaml().unwrap();
        assert!(
            redacted.contains("secret://profile/r2_prod"),
            "redacted YAML must contain canonical secret://profile/<id>: {redacted}"
        );
        assert!(
            redacted.contains("secret://profile/s3_backup"),
            "redacted YAML must contain canonical secret://profile/<id> for embedded profile: {redacted}"
        );
        assert!(!redacted.contains("AKIA_TOP_SECRET_KEY_VALUE"));
        assert!(!redacted.contains("SUPER_SECRET_R2_CREDENTIAL_999"));
        assert!(!redacted.contains("AKIA_S3_BACKUP_KEY_888"));
        assert!(!redacted.contains("S3_BACKUP_SECRET_PASSWORD_777"));

        let dbg = format!("{bundle:?}");
        assert!(!dbg.contains("AKIA_TOP_SECRET_KEY_VALUE"));
        assert!(!dbg.contains("SUPER_SECRET_R2_CREDENTIAL_999"));
        assert!(!dbg.contains("AKIA_S3_BACKUP_KEY_888"));
        assert!(!dbg.contains("S3_BACKUP_SECRET_PASSWORD_777"));
    }

    #[cfg(unix)]
    #[test]
    fn load_manifest_inputs_guards_against_cyclic_symlinks_and_max_depth() {
        use std::os::unix::fs::symlink;

        let dir = TempDir::new().expect("tempdir");
        write_file(
            &dir.path().join("01.yaml"),
            r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: base
spec:
  auth_idp:
    mode: disabled
"#,
        );
        let sub = dir.path().join("sub");
        fs::create_dir_all(&sub).expect("create sub");
        symlink(dir.path(), sub.join("loop")).expect("create cyclic symlink");

        let err = load_manifest_inputs_with_env(
            &[dir.path().to_path_buf()],
            true,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap_err();
        assert!(
            err.to_string().to_lowercase().contains("cyclic")
                || err.to_string().to_lowercase().contains("symlink"),
            "expected cyclic symlink error, got: {err}"
        );

        // Excessive nesting (> 32 levels) fails cleanly.
        let deep_root = TempDir::new().expect("deep tempdir");
        let mut cursor = deep_root.path().to_path_buf();
        for i in 0..35 {
            cursor = cursor.join(format!("d{i}"));
        }
        write_file(
            &cursor.join("deep.yaml"),
            r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: too-deep
spec:
  auth_idp:
    mode: disabled
"#,
        );
        let depth_err = load_manifest_inputs_with_env(
            &[deep_root.path().to_path_buf()],
            true,
            None,
            false,
            env_lookup(&[]),
        )
        .unwrap_err();
        assert!(
            depth_err.to_string().to_lowercase().contains("depth"),
            "expected max depth error, got: {depth_err}"
        );
    }

    #[test]
    fn loader_blocks_unallowlisted_env_exfiltration_and_symlink_escape() {
        let dir = TempDir::new().expect("tempdir");

        // 1. Disallow non-STREAM_* vars unless explicitly allowlisted.
        let unallowlisted_file = dir.path().join("exfil.yaml");
        write_file(
            &unallowlisted_file,
            r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-main
spec:
  id: r2_main
  provider: r2
  bucket: media
  secret_access_key: ${AWS_SECRET_ACCESS_KEY}
"#,
        );
        let err = load_manifest_inputs_with_env(
            std::slice::from_ref(&unallowlisted_file),
            false,
            None,
            false,
            env_lookup(&[("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/SECRET")]),
        )
        .unwrap_err();
        assert!(err.to_string().contains("AWS_SECRET_ACCESS_KEY"));
        assert!(!err.to_string().contains("wJalrXUtnFEMI/SECRET"));

        // Explicit allowlist permits it cleanly.
        let allowed = load_manifest_inputs_with_options(
            &[unallowlisted_file],
            &ManifestLoadOptions {
                recursive: false,
                allow_private_urls: false,
                env_allowlist: vec!["AWS_SECRET_ACCESS_KEY".into()],
                allow_secret_env: false,
            },
            None,
            env_lookup(&[("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/SECRET")]),
        )
        .unwrap();
        assert_eq!(allowed.resources.len(), 1);

        // 2. AST injection blocked AND secret redacted in validation errors.
        let ast_file = dir.path().join("ast-inj.yaml");
        write_file(
            &ast_file,
            r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: ast-test
spec:
  id: ${STREAM_MANIFEST_INJECTED_ID}
  provider: r2
  bucket: media
"#,
        );
        let secret_injection = "bad id\nkind: DeploymentManifest";
        let err = load_manifest_inputs_with_env(
            &[ast_file],
            false,
            None,
            false,
            env_lookup(&[("STREAM_MANIFEST_INJECTED_ID", secret_injection)]),
        )
        .unwrap_err();
        assert!(!err.to_string().contains(secret_injection));
        assert!(err
            .to_string()
            .contains("[REDACTED:STREAM_MANIFEST_INJECTED_ID]"));

        // 3. Symlink escaping root rejected on Unix + >10 MiB file rejected.
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let outside_dir = TempDir::new().expect("outside");
            write_file(
                &outside_dir.path().join("escape.yaml"),
                r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: esc
spec:
  auth_idp:
    mode: disabled
"#,
            );
            let jail = dir.path().join("jail");
            fs::create_dir_all(&jail).unwrap();
            symlink(
                outside_dir.path().join("escape.yaml"),
                jail.join("esc.yaml"),
            )
            .unwrap();
            let esc_err =
                load_manifest_inputs_with_env(&[jail], true, None, false, env_lookup(&[]))
                    .unwrap_err();
            assert!(
                esc_err.to_string().contains("escapes"),
                "expected escape error, got: {esc_err}"
            );
        }

        let huge_dir = TempDir::new().expect("huge");
        let huge_file = huge_dir.path().join("huge.yaml");
        let f = fs::File::create(&huge_file).unwrap();
        f.set_len(MAX_MANIFEST_FILE_BYTES + 1).unwrap();
        let huge_err =
            load_manifest_inputs_with_env(&[huge_file], false, None, false, env_lookup(&[]))
                .unwrap_err();
        assert!(huge_err.to_string().contains("maximum allowed size"));

        // 4. Deeply nested YAML & billion-laughs alias bombs rejected before OOM.
        let deep_yaml = format!("{}leaf: 1\n", "a:\n".repeat(40).replace('\n', "\n  "));
        let mut nested = "a:\n".to_string();
        for d in 1..=36usize {
            nested.push_str(&format!("{}k{d}:\n", "  ".repeat(d)));
        }
        nested.push_str(&format!("{}v: 1\n", "  ".repeat(37)));
        let deep_file = dir.path().join("deep.yaml");
        write_file(&deep_file, &nested);
        let deep_err =
            load_manifest_inputs_with_env(&[deep_file], false, None, false, env_lookup(&[]))
                .unwrap_err();
        assert!(
            deep_err.to_string().contains("maximum nesting depth"),
            "{deep_err}"
        );
        let _ = deep_yaml;

        // Reject YAML anchors/aliases outright, including small exponential bombs (< 64 aliases)
        // and non-alphanumeric YAML 1.2 alias names like `*+`.
        let small_exp_bomb = "a: &+ [1, 2, 3, 4]\nb: [*+, *+, *+, *+]\nc:\n  k1: [*+, *+]\n";
        let bomb_file = dir.path().join("bomb.yaml");
        write_file(&bomb_file, small_exp_bomb);
        let bomb_err =
            load_manifest_inputs_with_env(&[bomb_file], false, None, false, env_lookup(&[]))
                .unwrap_err();
        assert!(bomb_err.to_string().contains("alias"), "{bomb_err}");

        let quoted_wildcards = dir.path().join("wildcard.yaml");
        write_file(
            &quoted_wildcards,
            "api_version: streamstudio.io/v1alpha2\nkind: TenantQuota\nmetadata:\n  name: default\n  labels:\n    url: https://example.com/cb?a=1&b=2\nspec:\n  tenant_id: \"*\"\n  max_storage_bytes: 1024\n",
        );
        let ok_wild =
            load_manifest_inputs_with_env(&[quoted_wildcards], false, None, false, env_lookup(&[]))
                .unwrap();
        assert_eq!(ok_wild.resources.len(), 1);
    }

    #[test]
    fn rejects_stream_master_key_interpolation_by_default_and_handles_pem_block_scalars() {
        let dir = TempDir::new().expect("tempdir");

        // 1. STREAM_MASTER_KEY and STREAM_DATABASE__URL are blocked by default AND even with --allow-env alone.
        let master_exfil = dir.path().join("master.yaml");
        write_file(
            &master_exfil,
            "api_version: streamstudio.io/v1alpha1\nkind: RuntimePolicy\nmetadata:\n  name: p\n  labels:\n    leak: ${STREAM_MASTER_KEY}\nspec:\n  auth_idp:\n    mode: api_key\n",
        );
        assert!(load_manifest_inputs_with_env(
            std::slice::from_ref(&master_exfil),
            false,
            None,
            false,
            env_lookup(&[("STREAM_MASTER_KEY", "secret-master-key-val")]),
        )
        .is_err());

        // Even --allow-env STREAM_MASTER_KEY without allow_secret_env is blocked.
        assert!(load_manifest_inputs_with_options(
            std::slice::from_ref(&master_exfil),
            &ManifestLoadOptions {
                env_allowlist: vec!["STREAM_MASTER_KEY".into()],
                allow_secret_env: false,
                ..Default::default()
            },
            None,
            env_lookup(&[("STREAM_MASTER_KEY", "secret-master-key-val")]),
        )
        .is_err());

        // Arbitrary STREAM_* vars outside STREAM_MANIFEST_* / STREAM_PUBLIC_* are rejected by default.
        let non_manifest = dir.path().join("non-manifest.yaml");
        write_file(
            &non_manifest,
            "api_version: streamstudio.io/v1alpha1\nkind: RuntimePolicy\nmetadata:\n  name: p\n  labels:\n    env: ${STREAM_RANDOM_INTERNAL_VAR}\nspec:\n  auth_idp:\n    mode: api_key\n",
        );
        assert!(load_manifest_inputs_with_env(
            &[non_manifest],
            false,
            None,
            false,
            env_lookup(&[("STREAM_RANDOM_INTERNAL_VAR", "val")]),
        )
        .is_err());

        // STREAM_PUBLIC_* and STREAM_MANIFEST_* work without extra flags, and PEM/text block scalars
        // containing `*` or `&` characters do not falsely trigger YAML anchor/alias rejection.
        let block_scalar_pem = dir.path().join("pem-block.yaml");
        write_file(
            &block_scalar_pem,
            r#"
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: ${STREAM_PUBLIC_CLUSTER_NAME}
spec:
  topology: eks
  worker_executor: kubernetes_job
  worker_image: ghcr.io/example/worker:v1
  k8s_api_endpoint: https://eks.example.com:6443
  k8s_ca_cert_pem: |
    -----BEGIN CERTIFICATE-----
    *leading-star &leading-amp
    MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A
    -----END CERTIFICATE-----
  max_concurrent_jobs: 2
"#,
        );
        let ok_pem = load_manifest_inputs_with_env(
            &[block_scalar_pem],
            false,
            None,
            false,
            env_lookup(&[("STREAM_PUBLIC_CLUSTER_NAME", "eks-us-east")]),
        )
        .unwrap();
        assert_eq!(ok_pem.resources.len(), 1);
    }
}
