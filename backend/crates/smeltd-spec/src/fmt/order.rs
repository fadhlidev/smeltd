//! Which part of a definition a YAML value is, and the key order each part
//! is written in by `smeltd fmt`.

/// Where a value sits in a definition file. Only places with a canonical key
/// order are told apart; everything else is [`Place::Other`] and left alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    /// The document's top-level mapping.
    Root,
    /// The `nodes` or `tasks` list.
    Steps,
    /// One node or task.
    Step,
    /// The `links` list.
    Links,
    /// One link.
    Link,
    /// The `edges` list.
    Edges,
    /// One edge.
    Edge,
    /// The `params` mapping (parameter names, kept in written order).
    Params,
    /// One parameter declaration.
    Param,
    /// Anything else: step configs, layout, values. Never reordered.
    Other,
}

impl Place {
    /// Keys a mapping here starts with, in this order. Other keys follow in
    /// the order they were written. Empty means the order is left alone.
    pub(super) fn keys(self) -> &'static [&'static str] {
        match self {
            Self::Root => &[
                "apiVersion",
                "kind",
                "name",
                "description",
                "tags",
                "params",
                "timeout",
                "nodes",
                "tasks",
                "links",
                "edges",
                "layout",
                "notes",
            ],
            Self::Step => &[
                "id",
                "type",
                "copies",
                "movement",
                "partition_by",
                "for_each_record",
                "timeout",
                "retry",
            ],
            Self::Link => &["from", "to", "port", "input", "kind"],
            Self::Edge => &["from", "to", "when"],
            Self::Param => &["type", "default", "required", "description"],
            Self::Steps | Self::Links | Self::Edges | Self::Params | Self::Other => &[],
        }
    }

    /// Place of the value stored under `key` in a mapping here.
    pub(super) fn value(self, key: Option<&str>) -> Self {
        match (self, key) {
            (Self::Root, Some("nodes" | "tasks")) => Self::Steps,
            (Self::Root, Some("links")) => Self::Links,
            (Self::Root, Some("edges")) => Self::Edges,
            (Self::Root, Some("params")) => Self::Params,
            (Self::Params, Some(_)) => Self::Param,
            _ => Self::Other,
        }
    }

    /// Place of each item of a sequence here.
    pub(super) fn item(self) -> Self {
        match self {
            Self::Steps => Self::Step,
            Self::Links => Self::Link,
            Self::Edges => Self::Edge,
            _ => Self::Other,
        }
    }

    /// Sort rank of `key` in a mapping here: its index in [`Place::keys`],
    /// or one past the end for any other key (a stable sort then keeps those
    /// in written order).
    pub(super) fn rank(self, key: Option<&str>) -> usize {
        let keys = self.keys();
        key.and_then(|k| keys.iter().position(|c| *c == k))
            .unwrap_or(keys.len())
    }
}

#[cfg(test)]
mod tests {
    use super::Place;

    /// Lists lead to their items, the root to its lists, params to each param.
    #[test]
    fn places_follow_the_format() {
        assert_eq!(Place::Root.value(Some("nodes")), Place::Steps);
        assert_eq!(Place::Root.value(Some("tasks")), Place::Steps);
        assert_eq!(Place::Root.value(Some("links")), Place::Links);
        assert_eq!(Place::Root.value(Some("edges")), Place::Edges);
        assert_eq!(Place::Root.value(Some("params")), Place::Params);
        assert_eq!(Place::Root.value(Some("layout")), Place::Other);
        assert_eq!(Place::Root.value(None), Place::Other);
        assert_eq!(Place::Params.value(Some("day")), Place::Param);
        assert_eq!(Place::Step.value(Some("fields")), Place::Other);
        assert_eq!(Place::Steps.item(), Place::Step);
        assert_eq!(Place::Links.item(), Place::Link);
        assert_eq!(Place::Edges.item(), Place::Edge);
        assert_eq!(Place::Root.item(), Place::Other);
    }

    /// Known keys rank by position; unknown and missing keys rank last.
    #[test]
    fn ranks_keys() {
        assert_eq!(Place::Step.rank(Some("id")), 0);
        assert_eq!(Place::Step.rank(Some("partition_by")), 4);
        assert_eq!(Place::Step.rank(Some("limit")), 8);
        assert_eq!(Place::Step.rank(None), 8);
        assert_eq!(Place::Step.rank(Some("retry")), 7);
        assert_eq!(Place::Root.rank(Some("timeout")), 6);
        assert_eq!(Place::Other.rank(Some("id")), 0);
        assert!(Place::Other.keys().is_empty());
    }
}
