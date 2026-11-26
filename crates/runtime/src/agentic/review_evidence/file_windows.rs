//! Windowed file-extent algebra for the v58 proof-window contract.
//!
//! A producer read may acquire only part of a file; the proof records the
//! exact extents as (begin, end, total). This module is the pure normalization
//! layer the future acceptance policy needs: validate each window against the
//! same total, merge overlapping/adjacent extents, and answer whether the
//! merged set covers the whole body. It changes no verdict by itself.

use harness_contract::goal::ProofFileWindow;

/// Validate and merge windows of one file. A single total binds the set.
pub(crate) fn merge_windows(windows: &[ProofFileWindow]) -> Result<Vec<ProofFileWindow>, String> {
    let Some(total) = windows.first().map(|window| window.total) else {
        return Ok(Vec::new());
    };
    if total == 0 {
        return Err("file window total must be positive".into());
    }
    let mut sorted = Vec::with_capacity(windows.len());
    for window in windows {
        if window.total != total {
            return Err(format!(
                "file window totals differ: {} vs {total}",
                window.total
            ));
        }
        if window.begin >= window.end || window.end > total {
            return Err(format!(
                "file window [{}, {}) is outside 0..{total}",
                window.begin, window.end
            ));
        }
        sorted.push(window.clone());
    }
    sorted.sort_by_key(|window| (window.begin, window.end));
    let mut merged: Vec<ProofFileWindow> = Vec::with_capacity(sorted.len());
    for window in sorted {
        match merged.last_mut() {
            Some(last) if window.begin <= last.end => {
                last.end = last.end.max(window.end);
            }
            _ => merged.push(window),
        }
    }
    Ok(merged)
}

/// Whether the merged windows cover `[0, total)` with no gap.
pub(crate) fn windows_cover_total(windows: &[ProofFileWindow], total: u64) -> bool {
    let Ok(merged) = merge_windows(windows) else {
        return false;
    };
    let Some(first) = merged.first() else {
        return false;
    };
    first.begin == 0 && merged.last().is_some_and(|last| last.end == total)
        && merged.windows(2).all(|pair| pair[0].end == pair[1].begin)
}

/// Whether the merged windows fully contain `[begin, end)` for `total`.
pub(crate) fn windows_cover_extent(
    windows: &[ProofFileWindow],
    begin: u64,
    end: u64,
    total: u64,
) -> bool {
    if begin >= end || end > total {
        return false;
    }
    merge_windows(windows).is_ok_and(|merged| {
        merged.iter().any(|window| {
            window.total == total && window.begin <= begin && window.end >= end
        })
    })
}

/// Bytes actually acquired, after merging.
pub(crate) fn covered_bytes(windows: &[ProofFileWindow]) -> u64 {
    merge_windows(windows)
        .map(|merged| merged.iter().map(|window| window.end - window.begin).sum())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(begin: u64, end: u64, total: u64) -> ProofFileWindow {
        ProofFileWindow { begin, end, total }
    }

    #[test]
    fn overlapping_and_adjacent_windows_merge() {
        let merged = merge_windows(&[window(10, 20, 100), window(0, 10, 100), window(15, 30, 100)])
            .expect("valid windows");
        assert_eq!(merged, vec![window(0, 30, 100)]);
        assert_eq!(covered_bytes(&[window(10, 20, 100), window(0, 10, 100), window(15, 30, 100)]), 30);
    }

    #[test]
    fn a_gap_is_preserved_not_hidden() {
        let windows = [window(0, 10, 100), window(20, 30, 100)];
        let merged = merge_windows(&windows).expect("valid windows");
        assert_eq!(merged, vec![window(0, 10, 100), window(20, 30, 100)]);
        assert!(!windows_cover_total(&windows, 100));
    }

    #[test]
    fn a_complete_read_covers_the_total() {
        let windows = [window(0, 60, 100), window(40, 100, 100)];
        assert!(windows_cover_total(&windows, 100));
        assert_eq!(covered_bytes(&windows), 100);
        // One window already covering the body is the full-file case.
        assert!(windows_cover_total(&[window(0, 100, 100)], 100));
    }

    #[test]
    fn a_merged_window_covers_its_subranges_only() {
        let windows = [window(0, 10, 100), window(10, 30, 100)];
        assert!(windows_cover_extent(&windows, 5, 25, 100));
        assert!(windows_cover_extent(&windows, 0, 30, 100));
        assert!(!windows_cover_extent(&windows, 25, 35, 100));
        assert!(!windows_cover_extent(&windows, 0, 30, 90));
    }

    #[test]
    fn inconsistent_totals_or_out_of_range_windows_are_refused() {
        assert!(merge_windows(&[window(0, 10, 100), window(0, 10, 90)]).is_err());
        assert!(merge_windows(&[window(90, 110, 100)]).is_err());
        assert!(merge_windows(&[window(10, 10, 100)]).is_err());
        assert!(!windows_cover_total(&[window(90, 110, 100)], 100));
    }
}