//! Converter of the `formula` node: source formulas (spreadsheet syntax,
//! `[field]` references, `;` between arguments) become SQL expressions.
//!
//! The formula is parsed with `formualizer-parse` rather than by hand; the
//! translation covers operators, literals and a set of common functions.
//! Anything else makes the step a placeholder instead of a guess.

use formualizer_parse::LiteralValue;
use formualizer_parse::parser::{
    ASTNode, ASTNodeType, BinaryOperator, Parser, ReferenceType, UnaryOperator,
};
use formualizer_parse::types::FormulaDialect;
use serde_json::{Map, Value};

use crate::convert::Ctx;
use crate::{fields, xml};

/// `formula`: one `{ name, expression, type, scale }` per source formula.
/// A formula that replaces a field or doesn't translate makes the step a
/// placeholder.
pub fn formula(c: &mut Ctx<'_, '_>) {
    let mut out = Vec::new();
    for f in xml::children(c.node, "formula") {
        let Some(name) = xml::trimmed(f, "field_name") else {
            continue;
        };
        if let Some(old) = xml::trimmed(f, "replace_field") {
            return c.give_up(&format!(
                "formula \"{name}\" replaces field \"{old}\"; computed fields must be new."
            ));
        }
        let Some(source) = xml::trimmed(f, "formula_string") else {
            return c.give_up(&format!("formula \"{name}\" is empty."));
        };
        let expression = match to_sql(source) {
            // `${` would read as a variable reference; `$${` keeps it as text.
            Ok(sql) => sql.replace("${", "$${"),
            Err(why) => return c.give_up(&format!("formula \"{name}\" {why}")),
        };
        let mut m = Map::new();
        m.insert("name".into(), name.into());
        m.insert("expression".into(), expression.into());
        let raw_type = xml::trimmed(f, "value_type").filter(|t| !matches!(*t, "None" | "-"));
        if let Some(raw) = raw_type {
            match fields::value_type(Some(raw)) {
                Some(ty) => {
                    m.insert("type".into(), ty.into());
                    let scale = xml::trimmed(f, "value_precision")
                        .and_then(|p| p.parse::<i8>().ok())
                        .filter(|p| (0..=38).contains(p));
                    if let (Some(s), "big_number") = (scale, ty) {
                        m.insert("scale".into(), s.into());
                    }
                }
                None => c.changed(
                    "value_type",
                    &format!("formula \"{name}\" keeps the type its expression gives"),
                    Some(raw),
                ),
            }
        }
        out.push(Value::Object(m));
    }
    if out.is_empty() {
        return c.give_up("it computes no fields.");
    }
    c.set("fields", out);
}

/// The SQL expression of the source formula `source`.
///
/// # Errors
/// The rest of the sentence "formula X ..." when the formula doesn't parse
/// or uses something with no translation.
fn to_sql(source: &str) -> Result<String, String> {
    let text = format!("={}", source.trim_start_matches('='));
    let ast = Parser::new_with_dialect(text, FormulaDialect::OpenFormula)
        .map_err(|e| format!("doesn't parse: {}.", e.message))?
        .parse()
        .map_err(|e| format!("doesn't parse: {}.", e.message))?;
    sql(&ast)
}

/// SQL of one formula node. Every operation is parenthesised so the
/// source's precedence survives whatever SQL's is.
fn sql(n: &ASTNode) -> Result<String, String> {
    match &n.node_type {
        ASTNodeType::Literal(v) => literal(v),
        ASTNodeType::Reference {
            original,
            reference,
        } => match reference {
            // `[a.b]` comes back as `a!b`.
            ReferenceType::NamedRange(name) => Ok(ident(&name.replace('!', "."))),
            _ => Err(format!(
                "refers to {original}, which is not a [field] reference."
            )),
        },
        ASTNodeType::UnaryOp { op, expr } => {
            let e = sql(expr)?;
            match op {
                UnaryOperator::Plus => Ok(e),
                UnaryOperator::Minus => Ok(format!("(-{e})")),
                UnaryOperator::Percent => Ok(format!("({e} / 100.0)")),
                _ => Err(format!("uses the operator \"{op}\".")),
            }
        }
        ASTNodeType::BinaryOp { op, left, right } => {
            let (l, r) = (sql(left)?, sql(right)?);
            let infix = match op {
                BinaryOperator::Add => "+",
                BinaryOperator::Subtract => "-",
                BinaryOperator::Multiply => "*",
                // The source divides with decimals, whole numbers too.
                BinaryOperator::Divide => return Ok(format!("(CAST({l} AS DOUBLE) / {r})")),
                BinaryOperator::Power => return Ok(format!("power({l}, {r})")),
                // Empty for null, like the source.
                BinaryOperator::Concat => return Ok(format!("concat({l}, {r})")),
                BinaryOperator::Equal => "=",
                BinaryOperator::NotEqual => "<>",
                BinaryOperator::Less => "<",
                BinaryOperator::Greater => ">",
                BinaryOperator::LessEqual => "<=",
                BinaryOperator::GreaterEqual => ">=",
                _ => return Err(format!("uses the operator \"{op}\".")),
            };
            Ok(format!("({l} {infix} {r})"))
        }
        ASTNodeType::Function { name, args } => function(name, args),
        _ => Err("uses an expression form with no counterpart.".into()),
    }
}

/// SQL of a literal value.
fn literal(v: &LiteralValue) -> Result<String, String> {
    match v {
        LiteralValue::Int(i) => Ok(i.to_string()),
        LiteralValue::Number(f) if f.is_finite() => Ok(f.to_string()),
        LiteralValue::Text(t) => Ok(format!("'{}'", t.replace('\'', "''"))),
        LiteralValue::Boolean(b) => Ok(if *b { "TRUE" } else { "FALSE" }.into()),
        other => Err(format!(
            "holds the value {other}, which has no counterpart."
        )),
    }
}

/// `name` as a quoted SQL identifier, so any field name reads as written.
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// SQL of a call of the source function `name`.
fn function(name: &str, args: &[ASTNode]) -> Result<String, String> {
    let upper = name.to_ascii_uppercase();
    let a = args.iter().map(sql).collect::<Result<Vec<_>, _>>()?;
    let out = match (upper.as_str(), a.as_slice()) {
        ("IF", [cond, yes, no]) => format!("(CASE WHEN {cond} THEN {yes} ELSE {no} END)"),
        ("AND" | "OR", [_, ..]) => format!("({})", a.join(&format!(" {upper} "))),
        ("NOT", [x]) => format!("(NOT {x})"),
        ("ISBLANK", [x]) => format!("({x} IS NULL)"),
        ("INT", [x]) => format!("floor({x})"),
        // The source's result takes the sign of the divisor.
        ("MOD", [x, y]) => format!("((({x} % {y}) + {y}) % {y})"),
        ("ROUND", [x]) => format!("round({x})"),
        ("ROUND", [x, d]) => format!("round({x}, {d})"),
        ("ABS", [x]) => format!("abs({x})"),
        ("UPPER", [x]) => format!("upper({x})"),
        ("LOWER", [x]) => format!("lower({x})"),
        ("LEN", [x]) => format!("character_length({x})"),
        ("LEFT", [t]) => format!("left({t}, 1)"),
        ("LEFT", [t, n]) => format!("left({t}, {n})"),
        ("RIGHT", [t]) => format!("right({t}, 1)"),
        ("RIGHT", [t, n]) => format!("right({t}, {n})"),
        ("MID", [t, s, n]) => format!("substr({t}, {s}, {n})"),
        ("CONCATENATE", [_, ..]) => format!("concat({})", a.join(", ")),
        ("TODAY", []) => "current_date()".into(),
        ("NOW", []) => "now()".into(),
        ("TRUE", []) => "TRUE".into(),
        ("FALSE", []) => "FALSE".into(),
        (
            "IF" | "AND" | "OR" | "NOT" | "ISBLANK" | "INT" | "MOD" | "ROUND" | "ABS" | "UPPER"
            | "LOWER" | "LEN" | "LEFT" | "RIGHT" | "MID" | "CONCATENATE" | "TODAY" | "NOW" | "TRUE"
            | "FALSE",
            _,
        ) => {
            return Err(format!(
                "calls {upper} with {} argument{}.",
                a.len(),
                if a.len() == 1 { "" } else { "s" }
            ));
        }
        _ => return Err(format!("calls {upper}, which has no counterpart.")),
    };
    Ok(out)
}

#[cfg(test)]
#[path = "formula_tests.rs"]
mod tests;
