// SPDX-License-Identifier: Apache-2.0
//! Request maxima are admission conflicts, distinct from malformed pulls
//! and from the residue of an admitted byte-budget request.
use crate::{err, Answer};
use serde_json::Value;

pub(super) fn enforce(config: &Value, batch: i64, expires: i64, bytes: i64) -> Answer<()> {
    // Upstream checks batch first, then time, then bytes. Each reports its
    // configured bound (not the rejected request value).
    for (key, name, count) in [
        ("max_batch", "MaxRequestBatch", batch),
        ("max_expires", "MaxRequestExpires", expires),
        ("max_bytes", "MaxRequestMaxBytes", bytes),
    ] {
        if let Some(cap) = config[key].as_i64().filter(|cap| *cap > 0 && count > *cap) {
            let limit = if key == "max_expires" {
                duration_label(cap as u64)
            } else {
                cap.to_string()
            };
            return Err(err(409, 0, &format!("Exceeded {name} of {limit}")));
        }
    }
    Ok(())
}

fn with_unit(nanos: u64, scale: u64, digits: usize, unit: &str) -> String {
    let whole = nanos / scale;
    let fraction = nanos % scale;
    if fraction == 0 {
        return format!("{whole}{unit}");
    }
    let fractional = format!("{fraction:0digits$}");
    format!("{whole}.{}{unit}", fractional.trim_end_matches('0'))
}

// Go's duration spelling is part of the ordinary response description.
// Keep exact nanoseconds, do not round through floats or lose zero minutes
// and seconds when formatting an hour or minute boundary.
fn duration_label(nanos: u64) -> String {
    const SEC: u64 = 1_000_000_000;
    const MIN: u64 = 60 * SEC;
    const HOUR: u64 = 60 * MIN;
    match nanos {
        0 => "0s".into(),
        1..=999 => format!("{nanos}ns"),
        1_000..=999_999 => with_unit(nanos, 1_000, 3, "µs"),
        1_000_000..=999_999_999 => with_unit(nanos, 1_000_000, 6, "ms"),
        _ => {
            let seconds = with_unit(nanos % MIN, SEC, 9, "s");
            let minutes = (nanos / MIN) % 60;
            let hours = nanos / HOUR;
            if hours > 0 {
                format!("{hours}h{minutes}m{seconds}")
            } else if minutes > 0 {
                format!("{minutes}m{seconds}")
            } else {
                seconds
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn duration_labels_are_exact_across_units_and_zero_components() {
        for (nanos, want) in [
            (0, "0s"),
            (1, "1ns"),
            (1_001, "1.001µs"),
            (1_234_000, "1.234ms"),
            (999_999_999, "999.999999ms"),
            (1_250_000_000, "1.25s"),
            (60_300_004_005, "1m0.300004005s"),
            (3_661_000_000_000, "1h1m1s"),
            (3_600_000_000_001, "1h0m0.000000001s"),
        ] {
            assert_eq!(duration_label(nanos), want);
        }
    }

    #[test]
    fn limits_admit_equality_and_report_the_first_exceeded_constraint() {
        let cfg = json!({"max_batch":2,"max_expires":250_000_000,"max_bytes":4096});
        assert!(enforce(&cfg, 2, 250_000_000, 4096).is_ok());
        assert!(enforce(&cfg, 1, 0, 0).is_ok());
        for (b, t, m, label) in [
            (3, 300_000_000, 5000, "Exceeded MaxRequestBatch of 2"),
            (2, 300_000_000, 5000, "Exceeded MaxRequestExpires of 250ms"),
            (2, 250_000_000, 5000, "Exceeded MaxRequestMaxBytes of 4096"),
        ] {
            let err = enforce(&cfg, b, t, m).unwrap_err();
            assert_eq!(err["code"], 409);
            assert_eq!(err["description"], label);
        }
    }
}
