//! Human duration parsing (`240s`, `1h30m`) and formatting.

use std::time::Duration;

use crate::error::CoreError;

/// Unit suffixes with their length in milliseconds.
const UNITS: [(&str, u64); 5] = [
    ("ms", 1),
    ("s", 1_000),
    ("m", 60_000),
    ("h", 3_600_000),
    ("d", 86_400_000),
];

/// Parses `ms`, `s`, `m`, `h` and `d` units, alone or chained (`1h30m`).
///
/// Zero, negative values, fractions, a missing unit and totals above `u64::MAX` milliseconds are
/// errors.
pub fn parse_duration(input: &str) -> Result<Duration, CoreError> {
    let err = |reason: &'static str| CoreError::InvalidDuration {
        input: input.to_owned(),
        reason,
    };
    if input.is_empty() {
        return Err(err("empty"));
    }
    let mut rest = input;
    let mut total: u64 = 0;
    while !rest.is_empty() {
        let digits_end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        if digits_end == 0 {
            return Err(err("expected a number"));
        }
        let (digits, tail) = rest.split_at(digits_end);
        let unit_end = tail
            .find(|c: char| !c.is_ascii_alphabetic())
            .unwrap_or(tail.len());
        let (unit, next) = tail.split_at(unit_end);
        let factor = UNITS
            .iter()
            .find(|(name, _)| *name == unit)
            .map(|(_, factor)| *factor)
            .ok_or_else(|| err("unknown or missing unit (use ms, s, m, h or d)"))?;
        let value: u64 = digits.parse().map_err(|_| err("number too large"))?;
        let part = value
            .checked_mul(factor)
            .ok_or_else(|| err("duration overflows"))?;
        total = total
            .checked_add(part)
            .ok_or_else(|| err("duration overflows"))?;
        rest = next;
    }
    if total == 0 {
        return Err(err("must be greater than zero"));
    }
    Ok(Duration::from_millis(total))
}

/// Formats a duration with the largest units first (`1h30m`), truncating below one millisecond.
///
/// `parse_duration(&format_duration(d))` returns `d` for any whole-millisecond duration up to
/// `u64::MAX` milliseconds.
pub fn format_duration(duration: Duration) -> String {
    let mut millis = duration.as_millis();
    if millis == 0 {
        return "0ms".to_owned();
    }
    let mut out = String::new();
    for (unit, factor) in UNITS.iter().rev() {
        let factor = u128::from(*factor);
        let count = millis / factor;
        millis %= factor;
        if count > 0 {
            out.push_str(&count.to_string());
            out.push_str(unit);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn parses_single_units() {
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(parse_duration("240s").unwrap(), Duration::from_secs(240));
        assert_eq!(parse_duration("5m").unwrap(), Duration::from_secs(300));
        assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7_200));
        assert_eq!(parse_duration("1d").unwrap(), Duration::from_secs(86_400));
    }

    #[test]
    fn parses_compound_durations() {
        assert_eq!(parse_duration("1h30m").unwrap(), Duration::from_secs(5_400));
        assert_eq!(
            parse_duration("1d2h3m4s5ms").unwrap(),
            Duration::from_millis(93_784_005)
        );
    }

    #[test]
    fn rejects_malformed_input() {
        for bad in [
            "", "0", "0s", "0ms", "0h0m", "-5s", "+5s", "5", "s", "1.5h", "1x", "1 s", " 1s",
            "1s ", "1h30", "ms5",
        ] {
            assert!(parse_duration(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn rejects_overflow() {
        assert!(parse_duration("99999999999999999999s").is_err());
        assert!(parse_duration("18446744073709551615d").is_err());
        assert!(parse_duration("18446744073709551615ms1ms").is_err());
    }

    #[test]
    fn formats_compactly() {
        assert_eq!(format_duration(Duration::ZERO), "0ms");
        assert_eq!(format_duration(Duration::from_secs(5_400)), "1h30m");
        assert_eq!(format_duration(Duration::from_millis(1_001)), "1s1ms");
        assert_eq!(format_duration(Duration::from_secs(86_400)), "1d");
    }

    proptest! {
        #[test]
        fn format_then_parse_roundtrips(millis in 1u64..=u64::MAX) {
            let duration = Duration::from_millis(millis);
            prop_assert_eq!(parse_duration(&format_duration(duration)).unwrap(), duration);
        }

        #[test]
        fn parse_never_panics(input in "\\PC{0,24}") {
            let _ = parse_duration(&input);
        }

        #[test]
        fn parsed_durations_are_positive(input in "[0-9a-z]{0,12}") {
            if let Ok(duration) = parse_duration(&input) {
                prop_assert!(duration > Duration::ZERO);
            }
        }
    }
}
