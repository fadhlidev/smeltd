//! Column conversion between logical types, with optional format masks.
//!
//! Plain conversions go through `arrow-cast`. Masks use mature libraries:
//! `chrono` strftime patterns for dates (`%d/%m/%Y`), spreadsheet number
//! formats via `ssfmt` (`#,##0.00`), and `format_num_pattern` to read numbers
//! written with custom separators. A [`Converter`] checks its mask once when
//! built, then converts whole columns.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type};
use arrow_array::{Array, ArrayRef, Date32Array, StringArray, TimestampMicrosecondArray};
use arrow_cast::cast::{CastOptions, cast_with_options};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use chrono::format::{Item, Parsed, StrftimeItems};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime};
use format_num_pattern::NumberSymbols;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath, ValueType};

use super::{TIMESTAMP_TZ, data_type, describe, type_name};

/// How values are written as text, or read from it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Format {
    /// Pattern: `%d/%m/%Y` style for dates and times, `#,##0.00` style for numbers.
    #[serde(default)]
    pub mask: Option<String>,
    /// Decimal separator. Defaults to `.`.
    #[serde(default)]
    pub decimal: Option<char>,
    /// Thousands separator. Defaults to `,`.
    #[serde(default)]
    pub grouping: Option<char>,
}

impl Format {
    /// True when nothing was set, so plain conversion rules apply.
    fn is_plain(&self) -> bool {
        self.mask.is_none() && self.decimal.is_none() && self.grouping.is_none()
    }
}

/// A value that could not be converted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadValue {
    /// Row inside the converted column.
    pub row: usize,
    /// The value as text, for messages.
    pub value: String,
    /// What it should have been, in plain words ("a date").
    pub expected: &'static str,
}

impl BadValue {
    /// User-facing description of the problem.
    pub fn to_diagnostic(&self, mask: Option<&str>) -> Diagnostic {
        let hint = mask
            .map(|m| format!(" in the format {m}"))
            .unwrap_or_default();
        Diagnostic::error(format!(
            "\"{}\" is not {}{hint}.",
            self.value, self.expected
        ))
        .with_detail(format!("row {} of the batch", self.row))
    }
}

/// How the mask is applied, decided once from the source and target types.
#[derive(Debug)]
enum Plan {
    /// `arrow-cast` alone.
    Cast,
    /// Text read with a strftime pattern into a date or timestamp.
    ParseTime(Vec<Item<'static>>),
    /// Date or timestamp written with a strftime pattern.
    FormatTime(String),
    /// Number written with a spreadsheet number format.
    FormatNumber(Box<(ssfmt::NumberFormat, ssfmt::FormatOptions)>),
    /// Text with custom separators, cleaned up before casting.
    ParseNumber(NumberSymbols),
    /// Text checked to be valid JSON.
    CheckJson,
}

/// Converts columns of one Arrow type into one logical type.
#[derive(Debug)]
pub struct Converter {
    /// Target logical type.
    to: ValueType,
    /// Arrow type of the result.
    target: DataType,
    /// How to get there.
    plan: Plan,
}

impl Converter {
    /// Prepares a conversion from columns of type `from` to `to`, checking the
    /// format up front. `scale` sets digits after the point for `big_number`.
    /// Errors point at `format.mask` (or `format`) in the config.
    pub fn new(
        from: &DataType,
        to: ValueType,
        scale: Option<i8>,
        format: &Format,
    ) -> Result<Self, Diagnostic> {
        let target = data_type(to, scale);
        let source = source_type(from);
        let plan = plan(source, to, format)?;
        if matches!(plan, Plan::Cast) && !arrow_cast::can_cast_types(from, &target) {
            return Err(Diagnostic::error(format!(
                "{} values can't be turned into {}.",
                capitalise(source.map_or("these", describe)),
                describe(to)
            ))
            .with_detail(format!("no conversion from {from} to {target}")));
        }
        Ok(Self { to, target, plan })
    }

    /// Converts `array`. Values that don't fit become null and are listed in
    /// the second item, so callers can reject or route those records.
    pub fn convert_lenient(
        &self,
        array: &ArrayRef,
    ) -> Result<(ArrayRef, Vec<BadValue>), Diagnostic> {
        let out = match &self.plan {
            Plan::Cast => cast(array, &self.target, &CastOptions::default())?,
            Plan::ParseTime(items) => parse_time(&text(array)?, items, self.to),
            Plan::FormatTime(mask) => {
                let options = CastOptions {
                    safe: true,
                    format_options: FormatOptions::default()
                        .with_date_format(Some(mask))
                        .with_datetime_format(Some(mask))
                        .with_timestamp_format(Some(mask))
                        .with_timestamp_tz_format(Some(mask)),
                };
                cast(array, &DataType::Utf8, &options)?
            }
            Plan::FormatNumber(number) => {
                let (fmt, options) = number.as_ref();
                let numbers = cast(array, &DataType::Float64, &CastOptions::default())?;
                let numbers = numbers.as_primitive::<Float64Type>();
                Arc::new(
                    numbers
                        .iter()
                        .map(|v| v.and_then(|v| fmt.try_format(v, options).ok()))
                        .collect::<StringArray>(),
                )
            }
            Plan::ParseNumber(symbols) => {
                let cleaned: StringArray = text(array)?
                    .iter()
                    .map(|v| {
                        v.and_then(|v| {
                            let mut out = String::with_capacity(v.len());
                            format_num_pattern::core::clean_num(v, symbols, &mut out)
                                .ok()
                                .map(|()| out)
                        })
                    })
                    .collect();
                cast(
                    &(Arc::new(cleaned) as ArrayRef),
                    &self.target,
                    &CastOptions::default(),
                )?
            }
            Plan::CheckJson => {
                let source = cast(array, &DataType::Utf8, &CastOptions::default())?;
                Arc::new(
                    source
                        .as_string::<i32>()
                        .iter()
                        .map(|v| {
                            v.filter(|v| serde_json::from_str::<serde::de::IgnoredAny>(v).is_ok())
                        })
                        .collect::<StringArray>(),
                )
            }
        };
        let bad = bad_values(array, &out, describe(self.to))?;
        Ok((out, bad))
    }

    /// Converts `array`, failing on the first value that doesn't fit.
    pub fn convert(&self, array: &ArrayRef) -> Result<ArrayRef, BadValueOr> {
        let (out, bad) = self.convert_lenient(array).map_err(BadValueOr::Other)?;
        match bad.into_iter().next() {
            Some(b) => Err(BadValueOr::Bad(b)),
            None => Ok(out),
        }
    }

    /// Arrow type of converted columns.
    pub fn target(&self) -> &DataType {
        &self.target
    }
}

/// Why [`Converter::convert`] failed.
#[derive(Debug)]
pub enum BadValueOr {
    /// One value didn't fit the target type.
    Bad(BadValue),
    /// The column as a whole couldn't be converted.
    Other(Diagnostic),
}

/// Logical type of an Arrow data type (JSON columns count as text here).
fn source_type(dt: &DataType) -> Option<ValueType> {
    super::value_type(&arrow_schema::Field::new("", dt.clone(), true))
}

/// Picks how to convert, and checks the format fits the conversion.
fn plan(source: Option<ValueType>, to: ValueType, format: &Format) -> Result<Plan, Diagnostic> {
    use ValueType as T;
    let is_number = |t: Option<T>| matches!(t, Some(T::Integer | T::Number | T::BigNumber));
    let is_time = |t: Option<T>| matches!(t, Some(T::Date | T::Timestamp));
    let text_like = matches!(source, Some(T::String | T::Json));
    let mask = format.mask.as_deref();
    let plan = match (mask, to) {
        _ if to == T::Json && source != Some(T::Json) => Plan::CheckJson,
        (Some(m), T::Date | T::Timestamp) if text_like => Plan::ParseTime(strftime(m)?),
        (Some(m), T::String) if is_time(source) => {
            check_time_mask(m, source == Some(T::Date))?;
            Plan::FormatTime(m.to_owned())
        }
        (Some(m), T::String) if is_number(source) => {
            let fmt = ssfmt::NumberFormat::parse(m).map_err(|e| bad_mask(m, e))?;
            if fmt.is_date_format() {
                return Err(bad_mask(m, "date codes in a number format")
                    .with_detail("use a number pattern such as #,##0.00"));
            }
            let mut options = ssfmt::FormatOptions::default();
            options.locale.decimal_separator = format.decimal.unwrap_or('.');
            options.locale.thousands_separator = format.grouping.unwrap_or(',');
            Plan::FormatNumber(Box::new((fmt, options)))
        }
        (_, T::Integer | T::Number | T::BigNumber) if text_like && !format.is_plain() => {
            if let Some(m) = mask {
                ssfmt::NumberFormat::parse(m).map_err(|e| bad_mask(m, e))?;
            }
            Plan::ParseNumber(NumberSymbols {
                decimal_sep: format.decimal.unwrap_or('.'),
                decimal_grp: Some(format.grouping.unwrap_or(',')),
                ..NumberSymbols::new()
            })
        }
        (None, _) if format.is_plain() => Plan::Cast,
        _ => {
            return Err(Diagnostic::error(format!(
                "A format doesn't apply when turning {} into {}.",
                source.map_or("these values", describe),
                describe(to)
            ))
            .with_detail(format!(
                "format is used to read text into numbers or dates, or to write them as text; \
                 got {} -> {}",
                source.map_or("unknown", type_name),
                type_name(to)
            ))
            .at_path(KeyPath::root().key("format")));
        }
    };
    Ok(plan)
}

/// Parses a strftime pattern once, or explains what's wrong with it.
fn strftime(mask: &str) -> Result<Vec<Item<'static>>, Diagnostic> {
    StrftimeItems::new(mask)
        .parse_to_owned()
        .map_err(|e| bad_mask(mask, e))
}

/// Checks a strftime pattern can write a date (`date_only`) or a timestamp.
fn check_time_mask(mask: &str, date_only: bool) -> Result<(), Diagnostic> {
    let items = strftime(mask)?;
    let day = NaiveDate::default();
    let mut out = String::new();
    let written = if date_only {
        write!(out, "{}", day.format_with_items(items.iter()))
    } else {
        let at = day.and_time(NaiveTime::default()).and_utc().fixed_offset();
        write!(out, "{}", at.format_with_items(items.iter()))
    };
    written.map_err(|_| {
        bad_mask(mask, "it asks for a time, but dates have none")
            .with_detail("remove %H, %M, %S and similar codes, or convert to timestamp first")
    })
}

/// Error for a mask that can't be used.
fn bad_mask(mask: &str, why: impl std::fmt::Display) -> Diagnostic {
    Diagnostic::error(format!("The format \"{mask}\" can't be used."))
        .with_detail(why.to_string())
        .at_path(KeyPath::root().key("format").key("mask"))
}

/// Runs an Arrow cast, wrapping its error.
fn cast(array: &ArrayRef, to: &DataType, options: &CastOptions) -> Result<ArrayRef, Diagnostic> {
    cast_with_options(array, to, options).map_err(|e| {
        Diagnostic::error("These values can't be converted.").with_detail(e.to_string())
    })
}

/// The column as UTF-8 text.
fn text(array: &ArrayRef) -> Result<StringArray, Diagnostic> {
    let utf8 = cast(array, &DataType::Utf8, &CastOptions::default())?;
    Ok(utf8.as_string::<i32>().clone())
}

/// Reads dates or timestamps from text with a strftime pattern. Timestamps
/// without an offset in the pattern are taken as UTC; a pattern with only a
/// date gives midnight.
fn parse_time(text: &StringArray, items: &[Item<'static>], to: ValueType) -> ArrayRef {
    let parse = |s: &str| {
        let mut parsed = Parsed::new();
        chrono::format::parse(&mut parsed, s.trim(), items.iter()).ok()?;
        Some(parsed)
    };
    if to == ValueType::Date {
        let days: Date32Array = text
            .iter()
            .map(|v| {
                let d = parse(v?)?.to_naive_date().ok()?;
                Some(Date32Type::from_naive_date(d))
            })
            .collect();
        return Arc::new(days);
    }
    let micros: TimestampMicrosecondArray = text
        .iter()
        .map(|v| {
            let p = parse(v?)?;
            let at: DateTime<FixedOffset> = match p.offset() {
                Some(_) => p.to_datetime().ok()?,
                None => match p.to_naive_datetime_with_offset(0) {
                    Ok(dt) => dt.and_utc().fixed_offset(),
                    Err(_) => p
                        .to_naive_date()
                        .ok()?
                        .and_time(NaiveTime::default())
                        .and_utc()
                        .fixed_offset(),
                },
            };
            Some(at.timestamp_micros())
        })
        .collect();
    Arc::new(micros.with_timezone(TIMESTAMP_TZ))
}

/// Rows that had a value before conversion but are null after it.
fn bad_values(
    input: &ArrayRef,
    output: &ArrayRef,
    expected: &'static str,
) -> Result<Vec<BadValue>, Diagnostic> {
    if output.null_count() == input.null_count() {
        return Ok(Vec::new());
    }
    let shown =
        ArrayFormatter::try_new(input.as_ref(), &FormatOptions::default()).map_err(|e| {
            Diagnostic::error("These values can't be shown.").with_detail(e.to_string())
        })?;
    Ok((0..input.len())
        .filter(|&i| input.is_valid(i) && output.is_null(i))
        .map(|row| BadValue {
            row,
            value: shown.value(row).to_string(),
            expected,
        })
        .collect())
}

/// First letter in upper case, for messages starting with a type description.
fn capitalise(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_uppercase().chain(c).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use arrow_array::{BooleanArray, Decimal128Array, Float64Array, Int64Array};

    use super::*;

    /// Text column from optional values.
    fn strings(v: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(v.to_vec()))
    }

    /// Column values as text (null as `None`), to compare results easily.
    fn shown(a: &ArrayRef) -> Vec<Option<String>> {
        let s = cast_with_options(a, &DataType::Utf8, &CastOptions::default()).expect("text");
        s.as_string::<i32>()
            .iter()
            .map(|v| v.map(str::to_owned))
            .collect()
    }

    /// Format with only a mask.
    fn mask(m: &str) -> Format {
        Format {
            mask: Some(m.into()),
            ..Format::default()
        }
    }

    /// Converts leniently, panicking on whole-column errors.
    fn run(from: ArrayRef, to: ValueType, format: &Format) -> (ArrayRef, Vec<BadValue>) {
        Converter::new(from.data_type(), to, Some(2), format)
            .expect("converter")
            .convert_lenient(&from)
            .expect("convert")
    }

    /// Plain text converts to every scalar type; bad values are listed by row.
    #[test]
    fn casts_text_without_format() {
        let from = strings(&[Some("12"), Some("x"), None]);
        let (out, bad) = run(from.clone(), ValueType::Integer, &Format::default());
        assert_eq!(shown(&out), [Some("12".into()), None, None]);
        assert_eq!(
            bad,
            [BadValue {
                row: 1,
                value: "x".into(),
                expected: "a whole number"
            }]
        );
        let (out, _) = run(
            strings(&[Some("1.239")]),
            ValueType::BigNumber,
            &Format::default(),
        );
        assert_eq!(out.data_type(), &DataType::Decimal128(38, 2));
        assert_eq!(shown(&out), [Some("1.24".into())]);
        let (out, bad) = run(
            strings(&[Some("yes"), Some("no")]),
            ValueType::Boolean,
            &Format::default(),
        );
        assert!(bad.is_empty());
        assert_eq!(out.as_boolean(), &BooleanArray::from(vec![true, false]));
        let (out, _) = run(
            strings(&[Some("2026-11-15T10:00:00+07:00")]),
            ValueType::Timestamp,
            &Format::default(),
        );
        assert_eq!(shown(&out), [Some("2026-11-15T03:00:00Z".into())]);
    }

    /// Dates are read and written with strftime masks.
    #[test]
    fn dates_use_strftime_masks() {
        let (out, bad) = run(
            strings(&[Some("15/11/2026"), Some("2026-11-15")]),
            ValueType::Date,
            &mask("%d/%m/%Y"),
        );
        assert_eq!(shown(&out), [Some("2026-11-15".into()), None]);
        assert_eq!(bad[0].row, 1);
        assert_eq!(
            bad[0].to_diagnostic(Some("%d/%m/%Y")).summary,
            "\"2026-11-15\" is not a date in the format %d/%m/%Y."
        );
        let (text, _) = run(out, ValueType::String, &mask("%d %b %Y"));
        assert_eq!(shown(&text), [Some("15 Nov 2026".into()), None]);
    }

    /// Timestamps keep the offset written in the text, assume UTC otherwise,
    /// and accept date-only patterns as midnight.
    #[test]
    fn timestamps_use_offsets_or_utc() {
        let (out, _) = run(
            strings(&[Some("15/11/2026 10:30 +0700")]),
            ValueType::Timestamp,
            &mask("%d/%m/%Y %H:%M %z"),
        );
        assert_eq!(shown(&out), [Some("2026-11-15T03:30:00Z".into())]);
        let (out, _) = run(
            strings(&[Some("15/11/2026 10:30")]),
            ValueType::Timestamp,
            &mask("%d/%m/%Y %H:%M"),
        );
        assert_eq!(shown(&out), [Some("2026-11-15T10:30:00Z".into())]);
        let (out, _) = run(
            strings(&[Some("15/11/2026")]),
            ValueType::Timestamp,
            &mask("%d/%m/%Y"),
        );
        let (text, _) = run(out, ValueType::String, &mask("%Y-%m-%d %H:%M"));
        assert_eq!(shown(&text), [Some("2026-11-15 00:00".into())]);
    }

    /// Numbers are written with spreadsheet masks and custom separators.
    #[test]
    fn numbers_use_spreadsheet_masks() {
        let from: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(1234567.891),
            None,
            Some(-5.5),
        ]));
        let (out, _) = run(from.clone(), ValueType::String, &mask("#,##0.00"));
        assert_eq!(
            shown(&out),
            [Some("1,234,567.89".into()), None, Some("-5.50".into())]
        );
        let de = Format {
            mask: Some("#,##0.00".into()),
            decimal: Some(','),
            grouping: Some('.'),
        };
        let (out, _) = run(from, ValueType::String, &de);
        assert_eq!(shown(&out)[0].as_deref(), Some("1.234.567,89"));
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![42]));
        let (out, _) = run(ints, ValueType::String, &mask("0.0%"));
        assert_eq!(shown(&out), [Some("4200.0%".into())]);
    }

    /// Text with separators is read once a format is given.
    #[test]
    fn reads_numbers_with_separators() {
        let de = Format {
            decimal: Some(','),
            grouping: Some('.'),
            ..Format::default()
        };
        let (out, bad) = run(
            strings(&[Some("1.234,5"), Some("abc")]),
            ValueType::Number,
            &de,
        );
        assert_eq!(out.as_primitive::<Float64Type>().value(0), 1234.5);
        assert_eq!(bad.len(), 1);
        let (out, _) = run(
            strings(&[Some("$1,234.50")]),
            ValueType::BigNumber,
            &mask("#,##0.00"),
        );
        let d = out
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimal");
        assert_eq!(d.value(0), 123_450);
        let (out, bad) = run(strings(&[Some("12.5")]), ValueType::Integer, &mask("#,##0"));
        assert!(out.is_null(0));
        assert_eq!(bad.len(), 1);
    }

    /// JSON must parse; anything else in a JSON column is a bad value.
    #[test]
    fn json_is_checked() {
        let (out, bad) = run(
            strings(&[Some(r#"{"a":1}"#), Some("{oops"), None]),
            ValueType::Json,
            &Format::default(),
        );
        assert_eq!(shown(&out)[0].as_deref(), Some(r#"{"a":1}"#));
        assert_eq!(bad.iter().map(|b| b.row).collect::<Vec<_>>(), [1]);
        let nums: ArrayRef = Arc::new(Int64Array::from(vec![7]));
        let (out, bad) = run(nums, ValueType::Json, &Format::default());
        assert!(bad.is_empty());
        assert_eq!(shown(&out), [Some("7".into())]);
    }

    /// Strict conversion stops at the first bad value.
    #[test]
    fn strict_convert_reports_first_bad_value() {
        let from = strings(&[Some("1"), Some("a"), Some("b")]);
        let c = Converter::new(
            from.data_type(),
            ValueType::Integer,
            None,
            &Format::default(),
        )
        .expect("converter");
        match c.convert(&from) {
            Err(BadValueOr::Bad(b)) => assert_eq!((b.row, b.value.as_str()), (1, "a")),
            other => panic!("unexpected {other:?}"),
        }
        let ok = strings(&[Some("1")]);
        assert_eq!(c.convert(&ok).expect("ok").len(), 1);
        assert_eq!(c.target(), &DataType::Int64);
    }

    /// Broken or misplaced masks fail when the converter is built, at the mask.
    #[test]
    fn rejects_bad_masks_up_front() {
        let path = |d: Diagnostic| d.location.path.map(|p| p.to_string());
        let err =
            |from: DataType, to, f: &Format| Converter::new(&from, to, None, f).expect_err("fails");
        let d = err(DataType::Utf8, ValueType::Date, &mask("%Q"));
        assert_eq!(d.summary, "The format \"%Q\" can't be used.");
        assert_eq!(path(d).as_deref(), Some("format.mask"));
        let d = err(DataType::Date32, ValueType::String, &mask("%H:%M"));
        assert!(
            d.detail.as_deref().is_some_and(|s| s.contains("%H")),
            "{d:?}"
        );
        let d = err(DataType::Float64, ValueType::String, &mask("yyyy-mm-dd"));
        assert_eq!(d.summary, "The format \"yyyy-mm-dd\" can't be used.");
        let d = err(DataType::Float64, ValueType::String, &mask("[bad"));
        assert!(d.detail.is_some());
        let d = err(DataType::Boolean, ValueType::Integer, &mask("0"));
        assert_eq!(
            d.summary,
            "A format doesn't apply when turning true or false into a whole number."
        );
        assert_eq!(path(d).as_deref(), Some("format"));
        let d = err(DataType::Boolean, ValueType::Date, &Format::default());
        assert_eq!(
            d.summary,
            "True or false values can't be turned into a date."
        );
    }
}
