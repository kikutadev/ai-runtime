//! Shared definitions for online learning and offline evidence.
pub(crate) fn read_band(bytes: u64) -> u8 {
    match bytes {
        0 => 0,
        1..=67_108_863 => 1,
        _ => 2,
    }
}

pub(crate) fn median(values: &mut [u64]) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    Some(values[(values.len() - 1) / 2].midpoint(values[values.len() / 2]))
}

/// Reject unstable or zero-duration samples. The caller sets the minimum count.
pub(crate) fn stable_median(values: &mut [u64]) -> Option<u64> {
    let m = median(values)?;
    (values[0] > 0 && values.last().copied()? as f64 <= values[0] as f64 * 1.25).then_some(m)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn statistics_boundaries() {
        assert_eq!(read_band(0), 0);
        assert_eq!(read_band(64 * 1024 * 1024 - 1), 1);
        assert_eq!(read_band(64 * 1024 * 1024), 2);
        assert_eq!(median(&mut []), None);
        assert_eq!(median(&mut [u64::MAX, u64::MAX]), Some(u64::MAX));
        assert_eq!(stable_median(&mut [125, 100]), Some(112));
        assert_eq!(stable_median(&mut [126, 100]), None);
        assert_eq!(stable_median(&mut [0, 0]), None);
    }
}
