//! Palette groups for step types.
//!
//! Each node and task names one [`Category`]. Studio groups its palette by
//! it and `GET /api/v1/nodes` / `GET /api/v1/tasks` return it. The order of
//! the variants is the order Studio lists the groups in.

use serde::Serialize;
use utoipa::ToSchema;

/// Palette group of a node or task type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    /// Nodes that bring records in (files, tables, generators).
    Input,
    /// Nodes that write records out (files, tables).
    Output,
    /// Nodes that change fields or records one by one, or reorder them.
    Transform,
    /// Nodes that route, filter or join streams without changing records.
    Flow,
    /// Nodes that combine two streams on matching keys.
    Join,
    /// Nodes that enrich records from a table or another stream.
    Lookup,
    /// Nodes that aggregate records.
    Statistics,
    /// Steps that run user-written SQL, formulas or shell commands.
    Scripting,
    /// Steps that pass records or variables between a pipeline and its workflow.
    Workflow,
    /// Workflow tasks that start, end or call other definitions.
    General,
    /// Workflow tasks that check something and pass or fail.
    Conditions,
    /// Workflow tasks that send mail.
    Mail,
    /// Small helpers: logging, null handling, placeholders.
    Utility,
}

impl Category {
    /// Every category, in palette order.
    pub const ALL: [Self; 13] = [
        Self::Input,
        Self::Output,
        Self::Transform,
        Self::Flow,
        Self::Join,
        Self::Lookup,
        Self::Statistics,
        Self::Scripting,
        Self::Workflow,
        Self::General,
        Self::Conditions,
        Self::Mail,
        Self::Utility,
    ];

    /// Title shown above the group in the palette (`Input`, `Statistics`).
    pub fn label(self) -> &'static str {
        match self {
            Self::Input => "Input",
            Self::Output => "Output",
            Self::Transform => "Transform",
            Self::Flow => "Flow",
            Self::Join => "Join",
            Self::Lookup => "Lookup",
            Self::Statistics => "Statistics",
            Self::Scripting => "Scripting",
            Self::Workflow => "Workflow",
            Self::General => "General",
            Self::Conditions => "Conditions",
            Self::Mail => "Mail",
            Self::Utility => "Utility",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ALL` lists every variant once, in declaration (palette) order.
    #[test]
    fn all_is_sorted_and_unique() {
        let mut sorted = Category::ALL.to_vec();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted, Category::ALL);
    }

    /// The JSON id is the snake_case form of the label.
    #[test]
    fn serialises_as_lower_case_label() {
        for c in Category::ALL {
            let id = serde_json::to_value(c).expect("json");
            assert_eq!(id, c.label().to_lowercase(), "{c:?}");
        }
    }
}
