//! SQL compilation for DataFusion columnar execution and database pushdown.
//!
//! Translates supported pipeline transform nodes (`filter_records`,
//! `select_values`, `formula`, `sort`, `group_by`/`memory_group_by`) into
//! standard ANSI SQL queries compatible with both DataFusion and relational
//! databases (PostgreSQL, MySQL, SQLite).

use crate::condition::{Condition, Op as CondOp};
use crate::nodes::formula::FormulaConfig;
use crate::nodes::group_by::{GroupConfig, Op as AggOp};
use crate::nodes::select_values::SelectValuesConfig;
use crate::nodes::sort::{Nulls, Order, SortConfig};

/// One transform node in a columnar-eligible linear chain.
#[derive(Debug)]
pub(crate) enum TransformStep {
    /// `filter_records` (only `true` port connected).
    Filter(Condition),
    /// `select_values` (explicit projection/rename without type casts).
    Select(SelectValuesConfig),
    /// `formula` (computed SQL expressions without type casts or `remove`).
    Formula(FormulaConfig),
    /// `sort` (`ORDER BY`).
    Sort(SortConfig),
    /// `group_by` / `memory_group_by` (`GROUP BY` + SQL aggregates).
    GroupBy(GroupConfig),
}

/// Quotes a SQL identifier with double quotes, escaping embedded double quotes.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quotes a SQL string literal with single quotes, escaping embedded single quotes.
fn quote_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Converts a JSON literal value into a SQL literal expression.
fn json_to_sql(val: &serde_json::Value) -> Result<String, String> {
    match val {
        serde_json::Value::Null => Ok("NULL".to_string()),
        serde_json::Value::Bool(b) => Ok(if *b { "TRUE" } else { "FALSE" }.to_string()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        serde_json::Value::String(s) => Ok(quote_str(s)),
        _ => Err("complex JSON values are not supported in columnar SQL pushdown".to_string()),
    }
}

/// Translates a [`Condition`] tree into a SQL boolean predicate.
pub(crate) fn condition_to_sql(cond: &Condition) -> Result<String, String> {
    if let Some(all) = &cond.all {
        if all.is_empty() {
            return Ok("TRUE".to_string());
        }
        let parts: Result<Vec<String>, String> = all.iter().map(condition_to_sql).collect();
        return Ok(format!("({})", parts?.join(" AND ")));
    }
    if let Some(any) = &cond.any {
        if any.is_empty() {
            return Ok("FALSE".to_string());
        }
        let parts: Result<Vec<String>, String> = any.iter().map(condition_to_sql).collect();
        return Ok(format!("({})", parts?.join(" OR ")));
    }
    if let Some(inner) = &cond.not {
        let inner_sql = condition_to_sql(inner)?;
        return Ok(format!("(NOT ({inner_sql}))"));
    }

    let field = cond
        .field
        .as_deref()
        .ok_or_else(|| "filter_records condition missing field".to_string())?;
    let op = cond
        .op
        .ok_or_else(|| "filter_records condition missing op".to_string())?;
    let lhs = quote_ident(field);

    match op {
        CondOp::IsNull => Ok(format!("{lhs} IS NULL")),
        CondOp::IsNotNull => Ok(format!("{lhs} IS NOT NULL")),
        CondOp::In => {
            let arr = cond
                .value
                .as_ref()
                .and_then(|v| v.as_array())
                .ok_or_else(|| "`in` operator requires an array value".to_string())?;
            if arr.is_empty() {
                return Ok("FALSE".to_string());
            }
            let items: Result<Vec<String>, String> = arr.iter().map(json_to_sql).collect();
            Ok(format!("{lhs} IN ({})", items?.join(", ")))
        }
        CondOp::Contains | CondOp::StartsWith | CondOp::EndsWith => {
            let s = cond
                .value
                .as_ref()
                .and_then(|v| v.as_str())
                .ok_or_else(|| "string pattern operator requires a string value".to_string())?;
            let escaped = s.replace('%', "\\%").replace('_', "\\_");
            let pattern = match op {
                CondOp::Contains => format!("%{escaped}%"),
                CondOp::StartsWith => format!("{escaped}%"),
                CondOp::EndsWith => format!("%{escaped}"),
                _ => unreachable!(),
            };
            Ok(format!("{lhs} LIKE {}", quote_str(&pattern)))
        }
        CondOp::Matches => Err("`matches` regex operator is not pushed down to SQL".to_string()),
        CondOp::Eq | CondOp::Ne | CondOp::Lt | CondOp::Le | CondOp::Gt | CondOp::Ge => {
            let rhs = if let Some(other) = &cond.other {
                quote_ident(other)
            } else if let Some(val) = &cond.value {
                json_to_sql(val)?
            } else {
                return Err("comparison condition requires `value` or `other`".to_string());
            };
            let sym = match op {
                CondOp::Eq => "=",
                CondOp::Ne => "<>",
                CondOp::Lt => "<",
                CondOp::Le => "<=",
                CondOp::Gt => ">",
                CondOp::Ge => ">=",
                _ => unreachable!(),
            };
            Ok(format!("{lhs} {sym} {rhs}"))
        }
    }
}

/// Compiles a source expression (either a table name or `(subquery)`) and a
/// sequence of [`TransformStep`]s into a single executable SQL query.
pub(crate) fn compile_sql(base_from: &str, transforms: &[TransformStep]) -> Result<String, String> {
    if transforms.is_empty() {
        return Ok(format!("SELECT * FROM {base_from}"));
    }

    let mut current_from = base_from.to_string();
    let mut final_sql = String::new();

    for (idx, step) in transforms.iter().enumerate() {
        let alias = format!("_smeltd_s{idx}");
        let query = match step {
            TransformStep::Filter(cond) => {
                let pred = condition_to_sql(cond)?;
                format!("SELECT * FROM {current_from} WHERE {pred}")
            }
            TransformStep::Select(cfg) => {
                let fields = cfg.fields.as_ref().ok_or_else(|| {
                    "select_values without explicit `fields` is not eligible for SQL pushdown"
                        .to_string()
                })?;
                if cfg.keep_rest || !cfg.remove.is_empty() {
                    return Err(
                        "select_values with `keep_rest` or `remove` is not eligible for SQL pushdown"
                            .to_string(),
                    );
                }
                let mut cols = Vec::with_capacity(fields.len());
                for pick in fields {
                    if pick.ty.is_some() {
                        return Err(
                            "select_values with type casts is not eligible for SQL pushdown"
                                .to_string(),
                        );
                    }
                    let src = quote_ident(&pick.name);
                    match &pick.rename {
                        Some(rename) => cols.push(format!("{src} AS {}", quote_ident(rename))),
                        None => cols.push(src),
                    }
                }
                if cols.is_empty() {
                    return Err("select_values has no output fields".to_string());
                }
                format!("SELECT {} FROM {current_from}", cols.join(", "))
            }
            TransformStep::Formula(cfg) => {
                let mut exprs = Vec::with_capacity(cfg.fields.len());
                for f in &cfg.fields {
                    if f.ty.is_some() || f.remove {
                        return Err(
                            "formula with type casts or `remove: true` is not eligible for SQL pushdown"
                                .to_string(),
                        );
                    }
                    exprs.push(format!("({}) AS {}", f.expression, quote_ident(&f.name)));
                }
                if exprs.is_empty() {
                    format!("SELECT * FROM {current_from}")
                } else {
                    format!("SELECT *, {} FROM {current_from}", exprs.join(", "))
                }
            }
            TransformStep::Sort(cfg) => {
                if cfg.fields.is_empty() {
                    format!("SELECT * FROM {current_from}")
                } else {
                    let keys: Vec<String> = cfg
                        .fields
                        .iter()
                        .map(|k| {
                            let dir = match k.order {
                                Order::Ascending => "ASC",
                                Order::Descending => "DESC",
                            };
                            let nulls = match k.nulls {
                                Nulls::First => "NULLS FIRST",
                                Nulls::Last => "NULLS LAST",
                            };
                            format!("{} {dir} {nulls}", quote_ident(&k.name))
                        })
                        .collect();
                    format!("SELECT * FROM {current_from} ORDER BY {}", keys.join(", "))
                }
            }
            TransformStep::GroupBy(cfg) => {
                let mut select_items: Vec<String> =
                    cfg.group.iter().map(|g| quote_ident(g)).collect();
                for agg in &cfg.aggregates {
                    let expr = aggregate_to_sql(agg.op, agg.field.as_deref())?;
                    select_items.push(format!("{expr} AS {}", quote_ident(&agg.name)));
                }
                if select_items.is_empty() {
                    return Err("group_by has no group keys or aggregates".to_string());
                }
                if cfg.group.is_empty() {
                    format!("SELECT {} FROM {current_from}", select_items.join(", "))
                } else {
                    let group_cols: Vec<String> =
                        cfg.group.iter().map(|g| quote_ident(g)).collect();
                    format!(
                        "SELECT {} FROM {current_from} GROUP BY {}",
                        select_items.join(", "),
                        group_cols.join(", ")
                    )
                }
            }
        };

        final_sql = query;
        current_from = format!("({final_sql}) AS {alias}");
    }

    Ok(final_sql)
}

/// Translates a `group_by` aggregate op into its SQL function call.
fn aggregate_to_sql(op: AggOp, field: Option<&str>) -> Result<String, String> {
    let col = || -> Result<String, String> {
        let name = field.ok_or_else(|| "aggregate requires `field`".to_string())?;
        Ok(quote_ident(name))
    };
    match op {
        AggOp::Sum => Ok(format!("SUM({})", col()?)),
        AggOp::Average => Ok(format!("AVG({})", col()?)),
        AggOp::Min => Ok(format!("MIN({})", col()?)),
        AggOp::Max => Ok(format!("MAX({})", col()?)),
        AggOp::Count => Ok(format!("COUNT({})", col()?)),
        AggOp::CountDistinct => Ok(format!("COUNT(DISTINCT {})", col()?)),
        AggOp::CountRows => Ok("COUNT(*)".to_string()),
        _ => Err(format!(
            "aggregate op `{op:?}` is not eligible for SQL pushdown"
        )),
    }
}
