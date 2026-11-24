//! When a schedule fires: its cron pattern read in its time zone.
//!
//! Patterns are read by `croner` (5 fields, an optional leading seconds
//! field, `L`/`W`/`#`, and nicknames like `@daily`); time zones come from
//! the IANA database through `jiff` (bundled into the binary, so a
//! container without `/usr/share/zoneinfo` still knows them). Daylight
//! saving is handled by `croner`: a wall time skipped by a jump forward
//! fires at the first instant after the gap, a repeated one fires once.

use croner::Cron;
use croner::parser::CronParser;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ZonedDateTime};
use smeltd_core::{Diagnostic, Diagnostics, KeyPath};

/// Time zone of a schedule that names none.
pub const DEFAULT_TZ: &str = "UTC";

/// A cron pattern in a time zone: finds the instants it fires at.
#[derive(Debug, Clone)]
pub struct Plan {
    /// The parsed pattern.
    cron: Cron,
    /// Wall clock the pattern is read in.
    tz: TimeZone,
}

/// The problem with the cron pattern `pattern`, at key `cron`.
fn cron_problem(pattern: &str, why: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error(format!(
        "\"{pattern}\" isn't a cron pattern Smeltd can read ({why}). Write 5 fields \"minute hour day-of-month month day-of-week\", e.g. \"0 2 * * *\" for 02:00 every day."
    ))
    .with_detail(format!("cron `{pattern}`: {why}"))
    .at_path(KeyPath::root().key("cron"))
}

impl Plan {
    /// Reads `pattern` in the time zone `tz` (an IANA name such as
    /// `Asia/Jakarta`, or `UTC`).
    ///
    /// # Errors
    /// Every problem, at key `cron` or `timezone`: a pattern that can't be
    /// read or never fires, an unknown time zone.
    pub fn new(pattern: &str, tz: &str) -> Result<Self, Diagnostics> {
        let mut problems = Diagnostics::new();
        let cron = match CronParser::new().parse(pattern.trim()) {
            Ok(c) => Some(c),
            Err(e) => {
                problems.push(cron_problem(pattern, e));
                None
            }
        };
        let zone = TimeZone::get(tz).map_err(|e| {
            Diagnostic::error(format!(
                "\"{tz}\" isn't a known time zone. Use an IANA name such as \"Asia/Jakarta\" or \"UTC\"."
            ))
            .with_detail(format!("timezone `{tz}`: {e}"))
            .at_path(KeyPath::root().key("timezone"))
        });
        let zone = zone.map_err(|d| problems.push(d)).ok();
        let (Some(cron), Some(tz)) = (cron, zone) else {
            return Err(problems);
        };
        let plan = Self { cron, tz };
        if plan.next_after(Timestamp::now()).is_none() {
            let d = cron_problem(pattern, "it never matches a date");
            return Err(Diagnostics::from(d));
        }
        Ok(plan)
    }

    /// `t` on this plan's wall clock.
    fn zoned(&self, t: Timestamp) -> ZonedDateTime {
        t.to_zoned_datetime(self.tz.clone())
    }

    /// The first instant strictly after `t` the pattern fires at; `None`
    /// when it never fires again.
    pub fn next_after(&self, t: Timestamp) -> Option<Timestamp> {
        let z = self.cron.find_next_occurrence(&self.zoned(t), false).ok()?;
        Some(z.timestamp())
    }

    /// The last instant at or before `t` the pattern fired at.
    pub fn latest_at(&self, t: Timestamp) -> Option<Timestamp> {
        let z = self
            .cron
            .find_previous_occurrence(&self.zoned(t), true)
            .ok()?;
        Some(z.timestamp())
    }

    /// The next `n` instants after `t`, written in the plan's time zone
    /// (see [`Plan::format`]).
    pub fn upcoming(&self, t: Timestamp, n: usize) -> Vec<String> {
        self.cron
            .iter_after(self.zoned(t))
            .take(n)
            .map(|z| self.format(z.timestamp()))
            .collect()
    }

    /// `t` as RFC 3339 with the plan's UTC offset, e.g.
    /// `2026-11-25T02:00:00+07:00`, so the wall time reads as written.
    pub fn format(&self, t: Timestamp) -> String {
        self.zoned(t).strftime("%Y-%m-%dT%H:%M:%S%:z").to_string()
    }

    /// The pattern in plain English, e.g. "At 02:00".
    pub fn describe(&self) -> String {
        self.cron.describe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The instant written as RFC 3339 text.
    fn at(s: &str) -> Timestamp {
        s.parse().expect("timestamp")
    }

    /// Fire times follow the time zone's wall clock.
    #[test]
    fn fires_on_the_zone_wall_clock() {
        let p = Plan::new("0 2 * * *", "Asia/Jakarta").expect("plan");
        let next = p.next_after(at("2026-11-24T12:00:00Z")).expect("next");
        assert_eq!(next, at("2026-11-24T19:00:00Z"));
        assert_eq!(p.format(next), "2026-11-25T02:00:00+07:00");
        assert_eq!(
            p.upcoming(at("2026-11-24T12:00:00Z"), 2),
            ["2026-11-25T02:00:00+07:00", "2026-11-26T02:00:00+07:00"]
        );
        assert!(!p.describe().is_empty());
    }

    /// `next_after` is strict, `latest_at` inclusive.
    #[test]
    fn bounds() {
        let p = Plan::new("*/15 * * * *", DEFAULT_TZ).expect("plan");
        let t = at("2026-01-01T00:15:00Z");
        assert_eq!(p.next_after(t), Some(at("2026-01-01T00:30:00Z")));
        assert_eq!(p.latest_at(t), Some(t));
        assert_eq!(
            p.latest_at(at("2026-01-01T00:29:59Z")),
            Some(at("2026-01-01T00:15:00Z"))
        );
    }

    /// Seconds fields and nicknames are read.
    #[test]
    fn reads_extended_patterns() {
        let p = Plan::new("30 * * * * *", DEFAULT_TZ).expect("seconds");
        let next = p.next_after(at("2026-01-01T00:00:00Z"));
        assert_eq!(next, Some(at("2026-01-01T00:00:30Z")));
        let p = Plan::new("@daily", DEFAULT_TZ).expect("nickname");
        let next = p.next_after(at("2026-01-01T10:00:00Z"));
        assert_eq!(next, Some(at("2026-01-02T00:00:00Z")));
    }

    /// A wall time skipped by a jump to summer time fires right after the
    /// gap, so the day's run isn't lost.
    #[test]
    fn moves_times_lost_to_daylight_saving() {
        let p = Plan::new("30 2 * * *", "Europe/Berlin").expect("plan");
        // 2026-03-29 02:30 doesn't exist in Berlin.
        let next = p.next_after(at("2026-03-28T12:00:00Z")).expect("next");
        assert_eq!(p.format(next), "2026-03-29T03:00:00+02:00");
    }

    /// Bad patterns and zones are reported at their keys, both at once.
    #[test]
    fn reports_problems() {
        let ds = Plan::new("61 * * * *", "Mars/Base").expect_err("bad");
        let paths: Vec<_> = ds
            .iter()
            .map(|d| d.location.path.as_ref().map(ToString::to_string))
            .collect();
        assert_eq!(
            paths,
            [Some("cron".to_owned()), Some("timezone".to_owned())]
        );
        assert!(ds.iter().all(|d| d.is_error()));
        let ds = Plan::new("", DEFAULT_TZ).expect_err("empty");
        assert!(ds.first_error().expect("e").summary.contains("cron"));
    }

    /// A pattern that can't ever match is refused.
    #[test]
    fn refuses_patterns_that_never_fire() {
        let ds = Plan::new("0 0 30 2 *", DEFAULT_TZ).expect_err("never");
        let d = ds.first_error().expect("e");
        assert!(d.summary.contains("never matches"), "{}", d.summary);
    }
}
