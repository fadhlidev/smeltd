//! Per-node cache of the work done once per set of incoming fields.
//!
//! Nodes bind their config to the incoming fields (find columns, compile
//! expressions, pick converters) into a plan. Batches normally share one
//! schema, so the plan is built on the first batch and reused until the
//! fields change.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use smeltd_core::Diagnostic;

/// Holds the plan built for the last incoming fields seen.
pub(crate) struct PlanCache<P> {
    /// Fields the plan was built for, and the plan.
    slot: Option<(SchemaRef, P)>,
}

impl<P> Default for PlanCache<P> {
    /// An empty cache: the first batch builds the plan.
    fn default() -> Self {
        Self { slot: None }
    }
}

impl<P> PlanCache<P> {
    /// The plan for `schema`, calling `build` only when there is none yet or
    /// the fields differ from the last ones (same `Arc` is checked first, so
    /// the common case costs a pointer compare).
    ///
    /// # Errors
    /// Whatever `build` returns; the cache is then left empty.
    pub(crate) fn get(
        &mut self,
        schema: &SchemaRef,
        build: impl FnOnce(&SchemaRef) -> Result<P, Diagnostic>,
    ) -> Result<&mut P, Diagnostic> {
        let fits = self
            .slot
            .as_ref()
            .is_some_and(|(s, _)| Arc::ptr_eq(s, schema) || **s == **schema);
        if !fits {
            self.slot = None;
            self.slot = Some((schema.clone(), build(schema)?));
        }
        Ok(&mut self.slot.as_mut().expect("filled just above").1)
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    /// Schema with one integer field named `name`.
    fn schema(name: &str) -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, true)]))
    }

    /// Same `Arc` or equal fields reuse the plan; other fields rebuild it.
    #[test]
    fn builds_only_when_fields_change() {
        let mut cache = PlanCache::default();
        let mut builds = 0;
        let mut get = |cache: &mut PlanCache<usize>, s: &SchemaRef| {
            *cache
                .get(s, |_| {
                    builds += 1;
                    Ok(builds)
                })
                .expect("builds")
        };
        let a = schema("a");
        assert_eq!(get(&mut cache, &a), 1);
        assert_eq!(get(&mut cache, &a), 1);
        assert_eq!(get(&mut cache, &schema("a")), 1, "equal fields reuse");
        assert_eq!(get(&mut cache, &schema("b")), 2, "new fields rebuild");
        assert_eq!(get(&mut cache, &a), 3);
    }

    /// A failed build leaves no plan, so the next batch tries again.
    #[test]
    fn failed_build_is_not_kept() {
        let mut cache = PlanCache::default();
        let a = schema("a");
        assert_eq!(*cache.get(&a, |_| Ok(1)).expect("ok"), 1);
        let b = schema("b");
        let Err(err) = cache.get(&b, |_| Err(Diagnostic::error("no"))) else {
            panic!("expected an error");
        };
        assert_eq!(err.summary, "no");
        assert_eq!(*cache.get(&a, |_| Ok(2)).expect("ok"), 2, "rebuilt");
    }

    /// The plan can be changed in place and stays changed.
    #[test]
    fn plan_is_mutable() {
        let mut cache = PlanCache::default();
        let a = schema("a");
        *cache.get(&a, |_| Ok(1)).expect("ok") += 10;
        assert_eq!(*cache.get(&a, |_| Ok(0)).expect("ok"), 11);
    }
}
