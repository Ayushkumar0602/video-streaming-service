//! RFC 9110 HTTP `Range` header parser for single byte-range requests.

use thiserror::Error;

/// Errors produced when parsing or validating an HTTP `Range` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RangeError {
    /// Syntax is not a valid `bytes=` range specification.
    #[error("malformed HTTP Range header")]
    Malformed,
    /// Range cannot be satisfied for the given resource size (or uses multi-range syntax).
    #[error("unsatisfiable HTTP Range")]
    Unsatisfiable,
}

/// Parses a single-range `bytes=` HTTP `Range` header into inclusive `(start, end)` offsets.
///
/// Supports explicit (`bytes=start-end`, clamping `end` to `total_size - 1`),
/// open-ended (`bytes=start-`), and suffix (`bytes=-suffix_len`) byte ranges.
/// Rejects multi-range requests, empty resources (`total_size == 0`), and out-of-bounds
/// or inverted ranges with [`RangeError::Unsatisfiable`].
pub fn parse_http_range(header: &str, total_size: u64) -> Result<(u64, u64), RangeError> {
    let trimmed = header.trim();
    let prefix = trimmed.get(..6).ok_or(RangeError::Malformed)?;
    if !prefix.eq_ignore_ascii_case("bytes=") {
        return Err(RangeError::Malformed);
    }

    let spec = trimmed[6..].trim();
    if spec.is_empty() {
        return Err(RangeError::Malformed);
    }

    if spec.contains(',') {
        let mut count = 0usize;
        for part in spec.split(',') {
            let part = part.trim();
            parse_range_spec(part)?;
            count += 1;
        }
        if count > 1 {
            return Err(RangeError::Unsatisfiable);
        }
    }

    let parsed = parse_range_spec(spec)?;

    if total_size == 0 {
        return Err(RangeError::Unsatisfiable);
    }

    match parsed {
        RangeSpec::Suffix(suffix_len) => {
            if suffix_len == 0 {
                return Err(RangeError::Unsatisfiable);
            }
            let start = total_size.saturating_sub(suffix_len);
            Ok((start, total_size - 1))
        }
        RangeSpec::From(start) => {
            if start >= total_size {
                return Err(RangeError::Unsatisfiable);
            }
            Ok((start, total_size - 1))
        }
        RangeSpec::Bounds(start, end) => {
            if start > end || start >= total_size {
                return Err(RangeError::Unsatisfiable);
            }
            Ok((start, end.min(total_size - 1)))
        }
    }
}

enum RangeSpec {
    Suffix(u64),
    From(u64),
    Bounds(u64, u64),
}

fn parse_range_spec(spec: &str) -> Result<RangeSpec, RangeError> {
    let (start_str, end_str) = spec.split_once('-').ok_or(RangeError::Malformed)?;
    if end_str.contains('-') {
        return Err(RangeError::Malformed);
    }

    match (start_str.is_empty(), end_str.is_empty()) {
        (true, true) => Err(RangeError::Malformed),
        (true, false) => Ok(RangeSpec::Suffix(parse_ascii_u64(end_str)?)),
        (false, true) => Ok(RangeSpec::From(parse_ascii_u64(start_str)?)),
        (false, false) => Ok(RangeSpec::Bounds(
            parse_ascii_u64(start_str)?,
            parse_ascii_u64(end_str)?,
        )),
    }
}

fn parse_ascii_u64(s: &str) -> Result<u64, RangeError> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(RangeError::Malformed);
    }
    s.parse::<u64>().map_err(|_| RangeError::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_parser_handles_ows_suffix_bounds_and_invalid_cases() {
        assert_eq!(parse_http_range("bytes=0-3", 10), Ok((0, 3)));
        assert_eq!(parse_http_range("bytes= 0-3", 10), Ok((0, 3)));
        assert_eq!(parse_http_range("bytes=4-", 10), Ok((4, 9)));
        assert_eq!(parse_http_range("bytes=-4", 10), Ok((6, 9)));
        assert_eq!(parse_http_range("bytes=-50", 10), Ok((0, 9)));
        assert_eq!(parse_http_range("bytes=0-999", 10), Ok((0, 9)));

        assert_eq!(
            parse_http_range("bytes=0-0", 0),
            Err(RangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_http_range("bytes=10-12", 10),
            Err(RangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_http_range("bytes=5-2", 10),
            Err(RangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_http_range("bytes=0-1, 2-3", 10),
            Err(RangeError::Unsatisfiable)
        );
        assert_eq!(
            parse_http_range("bytes=-0", 10),
            Err(RangeError::Unsatisfiable)
        );

        assert_eq!(
            parse_http_range("items=0-3", 10),
            Err(RangeError::Malformed)
        );
        assert_eq!(parse_http_range("bytes=-", 10), Err(RangeError::Malformed));
        assert_eq!(
            parse_http_range("bytes=0-1,", 10),
            Err(RangeError::Malformed)
        );
    }
}
