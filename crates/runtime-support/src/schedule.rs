//! Cron and fixed-interval schedule parsing, validation, and DST-aware next-fire
//! evaluation shared by the IDL compiler and the Jobs scheduler runtime.

use jiff::civil::{Date, DateTime};
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::Timestamp;
use std::fmt;

/// Minimum allowed fixed interval for scheduled jobs (1 second).
pub const MIN_INTERVAL_MS: u64 = 1_000;

/// Error returned when a schedule expression or timezone is invalid.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScheduleParseError {
    message: String,
}

impl ScheduleParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ScheduleParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ScheduleParseError {}

/// A validated 5-field cron expression (`minute hour dom month dow`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CronSchedule {
    minutes: u64,
    hours: u32,
    days_of_month: u32,
    months: u16,
    days_of_week: u8,
    dom_wildcard: bool,
    dow_wildcard: bool,
}

impl CronSchedule {
    /// Parses a standard 5-field cron expression (`minute hour dom month dow`).
    pub fn parse(expression: &str) -> Result<Self, ScheduleParseError> {
        let fields: Vec<&str> = expression.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(ScheduleParseError::new(format!(
                "cron expression must have exactly 5 fields (minute hour dom month dow), got {}",
                fields.len()
            )));
        }
        let (minutes, _) = parse_field(fields[0], 0, 59, &[], false)?;
        let (hours, _) = parse_field(fields[1], 0, 23, &[], false)?;
        let (days_of_month, dom_wildcard) = parse_field(fields[2], 1, 31, &[], false)?;
        let (months, _) = parse_field(
            fields[3],
            1,
            12,
            &[
                ("JAN", 1),
                ("FEB", 2),
                ("MAR", 3),
                ("APR", 4),
                ("MAY", 5),
                ("JUN", 6),
                ("JUL", 7),
                ("AUG", 8),
                ("SEP", 9),
                ("OCT", 10),
                ("NOV", 11),
                ("DEC", 12),
            ],
            false,
        )?;
        let (days_of_week, dow_wildcard) = parse_field(
            fields[4],
            0,
            6,
            &[
                ("SUN", 0),
                ("MON", 1),
                ("TUE", 2),
                ("WED", 3),
                ("THU", 4),
                ("FRI", 5),
                ("SAT", 6),
            ],
            true,
        )?;

        Ok(Self {
            minutes,
            hours: hours as u32,
            days_of_month: days_of_month as u32,
            months: months as u16,
            days_of_week: days_of_week as u8,
            dom_wildcard,
            dow_wildcard,
        })
    }

    /// Computes the next fire timestamp (epoch milliseconds) strictly after
    /// `after_epoch_ms` in the given IANA timezone.
    ///
    /// DST rules:
    /// - Spring-forward nonexistent local times are skipped.
    /// - Fall-back ambiguous local times fire once on the first (`before`) occurrence.
    #[must_use]
    pub fn next_fire_after_ms(&self, after_epoch_ms: i64, tz: &TimeZone) -> Option<i64> {
        let after_ts = Timestamp::from_millisecond(after_epoch_ms).ok()?;
        let start_zoned = after_ts.to_zoned(tz.clone());
        let start_dt = start_zoned.datetime();

        let mut year = start_dt.year();
        let mut month = start_dt.month();
        let mut day = start_dt.day();
        let mut hour = start_dt.hour();
        let mut minute = start_dt.minute();

        // Search strictly after `after_ts`; start at the current civil minute
        // (or next minute if seconds/subsec are zero, we check `candidate_ts > after_ts`
        // explicitly so fall-back folds cannot double-fire).
        let max_year = year.saturating_add(8);

        while year <= max_year {
            if !bit_set(self.months as u64, month as u32) {
                if month == 12 {
                    year += 1;
                    month = 1;
                } else {
                    month += 1;
                }
                day = 1;
                hour = 0;
                minute = 0;
                continue;
            }

            let days_in_m = days_in_month(year, month);
            if day > days_in_m {
                if month == 12 {
                    year += 1;
                    month = 1;
                } else {
                    month += 1;
                }
                day = 1;
                hour = 0;
                minute = 0;
                continue;
            }

            let date = Date::new(year, month, day).ok()?;
            if !self.matches_day(date) {
                day += 1;
                hour = 0;
                minute = 0;
                continue;
            }

            if !bit_set(self.hours as u64, hour as u32) {
                if hour == 23 {
                    day += 1;
                    hour = 0;
                } else {
                    hour += 1;
                }
                minute = 0;
                continue;
            }

            if !bit_set(self.minutes, minute as u32) {
                if minute == 59 {
                    if hour == 23 {
                        day += 1;
                        hour = 0;
                    } else {
                        hour += 1;
                    }
                    minute = 0;
                } else {
                    minute += 1;
                }
                continue;
            }

            let dt = DateTime::new(year, month, day, hour, minute, 0, 0).ok()?;
            let resolved = match tz.to_ambiguous_timestamp(dt).offset() {
                AmbiguousOffset::Unambiguous { offset } => offset.to_timestamp(dt).ok(),
                // Spring-forward gap: skip nonexistent local time.
                AmbiguousOffset::Gap { .. } => None,
                // Fall-back fold: fire once on the first (`before`) occurrence.
                AmbiguousOffset::Fold { before, .. } => before.to_timestamp(dt).ok(),
            };

            if let Some(ts) = resolved {
                if ts > after_ts {
                    return Some(ts.as_millisecond());
                }
            }

            // Advance to next minute.
            if minute == 59 {
                if hour == 23 {
                    day += 1;
                    hour = 0;
                } else {
                    hour += 1;
                }
                minute = 0;
            } else {
                minute += 1;
            }
        }

        None
    }

    fn matches_day(&self, date: Date) -> bool {
        let dom_match = bit_set(self.days_of_month as u64, date.day() as u32);
        let dow = date.weekday().to_sunday_zero_offset() as u32;
        let dow_match = bit_set(self.days_of_week as u64, dow);
        if !self.dom_wildcard && !self.dow_wildcard {
            dom_match || dow_match
        } else {
            dom_match && dow_match
        }
    }
}

/// Validates an IANA timezone identifier (e.g., `"UTC"`, `"America/New_York"`).
pub fn parse_timezone(name: &str) -> Result<TimeZone, ScheduleParseError> {
    if name.is_empty() {
        return Err(ScheduleParseError::new("timezone must not be empty"));
    }
    TimeZone::get(name)
        .map_err(|_| ScheduleParseError::new(format!("unknown IANA timezone `{name}`")))
}

/// Validates a fixed interval in milliseconds (`>= 1_000`).
pub fn validate_interval_ms(every_ms: u64) -> Result<u64, ScheduleParseError> {
    if every_ms < MIN_INTERVAL_MS {
        return Err(ScheduleParseError::new(format!(
            "schedule interval must be at least 1s ({MIN_INTERVAL_MS}ms), got {every_ms}ms"
        )));
    }
    Ok(every_ms)
}

/// Computes the next fire timestamp strictly after `after_epoch_ms` for either
/// a cron expression + IANA timezone or a fixed interval in milliseconds.
pub fn next_fire_after_ms(
    cron: Option<&str>,
    every_ms: Option<u64>,
    timezone: &str,
    after_epoch_ms: i64,
) -> Result<i64, ScheduleParseError> {
    match (cron, every_ms) {
        (Some(expr), None) => {
            let parsed = CronSchedule::parse(expr)?;
            let tz = parse_timezone(timezone)?;
            parsed.next_fire_after_ms(after_epoch_ms, &tz).ok_or_else(|| {
                ScheduleParseError::new(format!(
                    "cron expression `{expr}` in timezone `{timezone}` has no upcoming fire time within 8 years"
                ))
            })
        }
        (None, Some(ms)) => {
            let ms = validate_interval_ms(ms)?;
            let step = i64::try_from(ms)
                .map_err(|_| ScheduleParseError::new("schedule interval exceeds i64 range"))?;
            after_epoch_ms
                .checked_add(step)
                .ok_or_else(|| ScheduleParseError::new("next fire timestamp overflow"))
        }
        _ => Err(ScheduleParseError::new(
            "schedule must specify exactly one of `cron` or `every`",
        )),
    }
}

/// Computes the latest missed fire time `<= now_epoch_ms` (and the next fire time
/// `> now_epoch_ms`) when `scheduled_for_ms <= now_epoch_ms` after downtime.
///
/// Returns `(latest_due_slot_ms, next_future_slot_ms)`.
pub fn resolve_due_and_next_ms(
    cron: Option<&str>,
    every_ms: Option<u64>,
    timezone: &str,
    due_slot_ms: i64,
    now_epoch_ms: i64,
) -> Result<(i64, i64), ScheduleParseError> {
    match (cron, every_ms) {
        (None, Some(ms)) => {
            let ms = validate_interval_ms(ms)?;
            let step = i64::try_from(ms)
                .map_err(|_| ScheduleParseError::new("schedule interval exceeds i64 range"))?;
            if due_slot_ms > now_epoch_ms {
                return Ok((due_slot_ms, due_slot_ms));
            }
            let elapsed = now_epoch_ms.saturating_sub(due_slot_ms);
            let jumps = elapsed / step;
            let latest_due = due_slot_ms.saturating_add(jumps.saturating_mul(step));
            let next_future = latest_due.saturating_add(step);
            Ok((latest_due, next_future))
        }
        (Some(expr), None) => {
            let parsed = CronSchedule::parse(expr)?;
            let tz = parse_timezone(timezone)?;
            let mut latest_due = due_slot_ms;
            // Fast-forward cleanly: if more than a few ticks were missed, advance
            // up to `now_epoch_ms` in bounded steps (checking `now_epoch_ms - 1`
            // if gap is huge).
            loop {
                let next = parsed.next_fire_after_ms(latest_due, &tz).ok_or_else(|| {
                    ScheduleParseError::new(format!(
                        "cron expression `{expr}` in timezone `{timezone}` has no upcoming fire time"
                    ))
                })?;
                if next > now_epoch_ms {
                    return Ok((latest_due, next));
                }
                latest_due = next;
            }
        }
        _ => Err(ScheduleParseError::new(
            "schedule must specify exactly one of `cron` or `every`",
        )),
    }
}

fn bit_set(mask: u64, bit: u32) -> bool {
    bit < 64 && ((mask >> bit) & 1) == 1
}

fn days_in_month(year: i16, month: i8) -> i8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if leap {
                29
            } else {
                28
            }
        }
        _ => 31,
    }
}

fn parse_field(
    raw: &str,
    min: u32,
    max: u32,
    names: &[(&str, u32)],
    allow_sunday_7: bool,
) -> Result<(u64, bool), ScheduleParseError> {
    if raw.is_empty() {
        return Err(ScheduleParseError::new("empty cron field"));
    }
    let wildcard = raw == "*";
    let mut mask = 0_u64;
    for part in raw.split(',') {
        if part.is_empty() {
            return Err(ScheduleParseError::new(format!(
                "empty list item in cron field `{raw}`"
            )));
        }
        let (range_part, step) = match part.split_once('/') {
            Some((left, step_str)) => {
                let step: u32 = step_str.parse().map_err(|_| {
                    ScheduleParseError::new(format!("invalid cron step `{step_str}` in `{raw}`"))
                })?;
                if step == 0 {
                    return Err(ScheduleParseError::new(format!(
                        "cron step must be positive in `{raw}`"
                    )));
                }
                (left, step)
            }
            None => (part, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((lo_str, hi_str)) = range_part.split_once('-') {
            let lo = parse_atom(lo_str, min, max, names, allow_sunday_7, raw)?;
            let hi = parse_atom(hi_str, min, max, names, allow_sunday_7, raw)?;
            if lo > hi {
                // Allow wrapping Sunday `7` at the end of a range like `5-7` (`5..=6` + `0`).
                if allow_sunday_7 && hi == 0 && hi_str.trim() == "7" {
                    for v in (lo..=6).step_by(step as usize) {
                        mask |= 1_u64 << v;
                    }
                    if (7 - lo) % step == 0 {
                        mask |= 1_u64 << 0;
                    }
                    continue;
                }
                return Err(ScheduleParseError::new(format!(
                    "invalid cron range `{range_part}` in `{raw}`"
                )));
            }
            (lo, hi)
        } else {
            let value = parse_atom(range_part, min, max, names, allow_sunday_7, raw)?;
            if part.contains('/') {
                (value, max)
            } else {
                (value, value)
            }
        };

        let mut cur = start;
        while cur <= end {
            mask |= 1_u64 << cur;
            match cur.checked_add(step) {
                Some(next) => cur = next,
                None => break,
            }
        }
    }
    if mask == 0 {
        return Err(ScheduleParseError::new(format!(
            "cron field `{raw}` matched no values"
        )));
    }
    Ok((mask, wildcard))
}

fn parse_atom(
    raw: &str,
    min: u32,
    max: u32,
    names: &[(&str, u32)],
    allow_sunday_7: bool,
    full_field: &str,
) -> Result<u32, ScheduleParseError> {
    let trimmed = raw.trim();
    if let Ok(num) = trimmed.parse::<u32>() {
        if allow_sunday_7 && num == 7 {
            return Ok(0);
        }
        if num < min || num > max {
            return Err(ScheduleParseError::new(format!(
                "cron value `{num}` out of range {min}..={max} in `{full_field}`"
            )));
        }
        return Ok(num);
    }
    let upper = trimmed.to_ascii_uppercase();
    if let Some((_, value)) = names.iter().find(|(label, _)| *label == upper) {
        return Ok(*value);
    }
    Err(ScheduleParseError::new(format!(
        "invalid cron token `{trimmed}` in `{full_field}`"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts_ms(iso: &str) -> i64 {
        iso.parse::<Timestamp>()
            .expect("valid RFC3339 timestamp")
            .as_millisecond()
    }

    #[test]
    fn cron_basic_utc_and_named_fields() {
        let sched = CronSchedule::parse("15 2 * * MON-FRI").unwrap();
        let tz = parse_timezone("UTC").unwrap();
        // 2026-12-04 is a Friday.
        let after = ts_ms("2026-12-04T02:15:00Z");
        let next = sched.next_fire_after_ms(after, &tz).unwrap();
        // Skips Saturday/Sunday -> Monday 2026-12-07T02:15:00Z.
        assert_eq!(next, ts_ms("2026-12-07T02:15:00Z"));
    }

    #[test]
    fn cron_dst_spring_forward_skips_nonexistent_local_time() {
        // America/New_York springs forward on 2026-03-08 at 02:00 -> 03:00 (02:30 does not exist).
        let sched = CronSchedule::parse("30 2 * * *").unwrap();
        let tz = parse_timezone("America/New_York").unwrap();
        let after = ts_ms("2026-03-07T07:30:00Z"); // 2026-03-07 02:30 EST (-05:00)
        let next = sched.next_fire_after_ms(after, &tz).unwrap();
        // 2026-03-08 02:30 is skipped -> 2026-03-09 02:30 EDT (-04:00) = 06:30Z.
        assert_eq!(next, ts_ms("2026-03-09T06:30:00Z"));
    }

    #[test]
    fn cron_dst_fall_back_fires_once_on_first_occurrence() {
        // America/New_York falls back on 2026-11-01 at 02:00 EDT -> 01:00 EST (01:30 occurs twice).
        let sched = CronSchedule::parse("30 1 * * *").unwrap();
        let tz = parse_timezone("America/New_York").unwrap();
        let before_fold = ts_ms("2026-11-01T05:00:00Z"); // 01:00 EDT
        let first = sched.next_fire_after_ms(before_fold, &tz).unwrap();
        // First 01:30 EDT (-04:00) = 05:30Z.
        assert_eq!(first, ts_ms("2026-11-01T05:30:00Z"));
        // Calling again right after the first 01:30 must NOT fire the second 01:30 EST (06:30Z);
        // it must advance to 2026-11-02 01:30 EST (-05:00) = 06:30Z on Nov 2.
        let second = sched.next_fire_after_ms(first, &tz).unwrap();
        assert_eq!(second, ts_ms("2026-11-02T06:30:00Z"));
    }

    #[test]
    fn interval_validation_and_resolve_due_and_next() {
        assert!(validate_interval_ms(999).is_err());
        assert_eq!(validate_interval_ms(1_000).unwrap(), 1_000);

        // Missed 3 ticks of a 10s schedule: due_slot=100_000, now=135_000.
        let (latest_due, next_future) =
            resolve_due_and_next_ms(None, Some(10_000), "UTC", 100_000, 135_000).unwrap();
        assert_eq!(latest_due, 130_000);
        assert_eq!(next_future, 140_000);
    }

    #[test]
    fn rejects_invalid_cron_and_timezone() {
        assert!(CronSchedule::parse("* * * *").is_err());
        assert!(CronSchedule::parse("60 * * * *").is_err());
        assert!(CronSchedule::parse("*/0 * * * *").is_err());
        assert!(parse_timezone("Mars/Olympus_Mons").is_err());
        assert!(parse_timezone("").is_err());
    }
}
