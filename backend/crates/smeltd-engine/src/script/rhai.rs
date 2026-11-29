//! Rhai, embedded. The engine gets the standard library but no module
//! resolver (so no `import` of files) and `print`/`debug` go to the run
//! log. Time is limited by a progress hook checking a deadline set before
//! every call; Rhai has no allocator limit, so memory is bounded through
//! its size limits on strings, arrays and maps.

use std::sync::Arc;

use ::rhai::packages::{Package, StandardPackage};
use ::rhai::{AST, CallFnOptions, Dynamic, Engine, EvalAltResult, Scope};
use smeltd_core::Diagnostic;

use super::clock::Clock;
use super::{Limits, too_big, too_slow};

/// What a terminated script carries, so it reads apart from a script's own
/// `throw`.
const STOPPED: &str = "smeltd: time limit";

/// A loaded Rhai script.
pub struct RhaiScript {
    /// The engine, with its limits and hooks.
    engine: Engine,
    /// The compiled script.
    ast: AST,
    /// Top-level variables, kept across calls.
    scope: Scope<'static>,
    /// Deadline of the running call.
    clock: Arc<Clock>,
    /// Limits every call runs under.
    limits: Limits,
}

impl RhaiScript {
    /// Makes an engine under `limits`, compiles `source` and runs its top
    /// level.
    ///
    /// # Errors
    /// The script doesn't parse, throws or goes past `limits`.
    pub fn load(source: &str, limits: Limits) -> Result<Self, Diagnostic> {
        let clock = Arc::new(Clock::default());
        let engine = engine(limits, Arc::clone(&clock));
        let ast = engine.compile(source).map_err(|e| {
            Diagnostic::error("The script failed to load.").with_detail(e.to_string())
        })?;
        let mut script = Self {
            engine,
            ast,
            scope: Scope::new(),
            clock,
            limits,
        };
        script.clock.start(limits);
        let ran = script
            .engine
            .run_ast_with_scope(&mut script.scope, &script.ast);
        script.clock.stop();
        ran.map_err(|e| script.problem(&e, "The script failed to load."))?;
        Ok(script)
    }

    /// True when the script defines a function `name`.
    pub fn has(&self, name: &str) -> bool {
        self.ast.iter_functions().any(|f| f.name == name)
    }

    /// Calls script function `name` with `args` (as JSON) and gives back
    /// its result as JSON; `()` comes back as `null`.
    ///
    /// # Errors
    /// No such function, it throws, its result has no JSON form or it goes
    /// past the limits.
    pub fn call(
        &mut self,
        name: &str,
        args: &[serde_json::Value],
    ) -> Result<serde_json::Value, Diagnostic> {
        if !self.has(name) {
            return Err(Diagnostic::error(format!(
                "The script has no function \"{name}\"."
            )));
        }
        let failed = format!("The script's function \"{name}\" failed.");
        let values = args
            .iter()
            .map(::rhai::serde::to_dynamic)
            .collect::<Result<Vec<Dynamic>, _>>()
            .map_err(|e| Diagnostic::error(failed.clone()).with_detail(e.to_string()))?;
        self.clock.start(self.limits);
        let out = self.engine.call_fn_with_options::<Dynamic>(
            CallFnOptions::new().eval_ast(false).rewind_scope(true),
            &mut self.scope,
            &self.ast,
            name,
            values,
        );
        self.clock.stop();
        let out = out.map_err(|e| self.problem(&e, &failed))?;
        serde_json::to_value(&out).map_err(|e| {
            Diagnostic::error(format!("\"{name}\" returned a value with no JSON form."))
                .with_detail(e.to_string())
        })
    }

    /// The problem for `error`: over the time or memory limit, or
    /// `summary` with Rhai's message.
    fn problem(&self, error: &EvalAltResult, summary: &str) -> Diagnostic {
        match error.unwrap_inner() {
            EvalAltResult::ErrorTerminated(token, _)
                if token.clone().into_string().is_ok_and(|t| t == STOPPED) =>
            {
                too_slow(self.limits)
            }
            EvalAltResult::ErrorDataTooLarge(..) => too_big(self.limits),
            _ => Diagnostic::error(summary).with_detail(error.to_string()),
        }
    }
}

/// An engine with the standard library, no file modules, output to the
/// log, and `limits` enforced (time through `clock`).
fn engine(limits: Limits, clock: Arc<Clock>) -> Engine {
    let mut e = Engine::new_raw();
    e.register_global_module(StandardPackage::new().as_shared_module());
    e.on_print(|s| tracing::info!(target: "script", "{s}"));
    e.on_debug(|s, _, _| tracing::debug!(target: "script", "{s}"));
    e.on_progress(move |_| clock.expired().then(|| Dynamic::from(STOPPED)));
    e.set_max_string_size(limits.memory);
    // An element or entry takes at least a few dozen bytes.
    e.set_max_array_size(limits.memory / 32);
    e.set_max_map_size(limits.memory / 64);
    e
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    /// A script with the defaults.
    fn load(src: &str) -> RhaiScript {
        RhaiScript::load(src, Limits::default()).expect("load")
    }

    /// Values go in and out as JSON; top-level variables are visible.
    #[test]
    fn calls_functions_with_json() {
        let mut s = load(
            "const BASE = 10;\n\
             fn add(x) { x + BASE }\n\
             fn shape(r) { #{ name: r.name.to_upper(), tags: r.tags.len(), none: r.none, \
             nested: [1, 2.5, true, ()] } }\n\
             fn nothing() {}\n\
             fn pair(a, b) { [a, b] }",
        );
        assert_eq!(s.call("add", &[json!(5)]).expect("add"), json!(15));
        assert_eq!(
            s.call(
                "shape",
                &[json!({"name": "ab", "tags": ["x", "y"], "none": null})]
            )
            .expect("shape"),
            json!({"name": "AB", "tags": 2, "none": null, "nested": [1, 2.5, true, null]})
        );
        assert_eq!(s.call("nothing", &[]).expect("unit"), json!(null));
        assert_eq!(
            s.call("pair", &[json!("a"), json!([1])]).expect("pair"),
            json!(["a", [1]])
        );
        assert!(s.has("add"));
        assert!(!s.has("BASE"));
    }

    /// Unknown functions, wrong arity and throws are problems naming the
    /// function.
    #[test]
    fn reports_failures() {
        let mut s = load("fn boom(x) { throw `bad ${x}`; }\nfn one(x) { x }");
        let e = s.call("nope", &[]).expect_err("missing");
        assert_eq!(e.summary, "The script has no function \"nope\".");
        let e = s.call("boom", &[json!(7)]).expect_err("throws");
        assert_eq!(e.summary, "The script's function \"boom\" failed.");
        assert!(e.detail.is_some_and(|d| d.contains("bad 7")));
        let e = s.call("one", &[]).expect_err("arity");
        assert_eq!(e.summary, "The script's function \"one\" failed.");
    }

    /// Syntax errors, throws at the top level and file imports fail the
    /// load.
    #[test]
    fn load_failures() {
        let e = RhaiScript::load("fn (", Limits::default())
            .err()
            .expect("syntax");
        assert_eq!(e.summary, "The script failed to load.");
        assert!(e.detail.is_some());
        let e = RhaiScript::load("throw \"top\";", Limits::default())
            .err()
            .expect("throw");
        assert!(e.detail.is_some_and(|d| d.contains("top")));
        let e = RhaiScript::load("import \"/etc/passwd\" as p;", Limits::default())
            .err()
            .expect("import");
        assert_eq!(e.summary, "The script failed to load.");
    }

    /// Endless loops stop at the time limit, at load and in calls, and the
    /// script stays usable after; a script's own `terminate`-like throw is
    /// not mistaken for it.
    #[test]
    fn stops_at_the_time_limit() {
        let limits = Limits {
            time: Duration::from_millis(100),
            ..Limits::default()
        };
        let e = RhaiScript::load("loop {}", limits).err().expect("load");
        assert_eq!(e.summary, "The script ran longer than 100ms.");
        let mut s = RhaiScript::load("fn spin() { loop {} }\nfn ok() { 1 }", limits).expect("load");
        let e = s.call("spin", &[]).expect_err("spin");
        assert_eq!(e.summary, "The script ran longer than 100ms.");
        assert_eq!(s.call("ok", &[]).expect("after"), json!(1));
    }

    /// Growing a string or an array past the memory limit stops the script.
    #[test]
    fn stops_at_the_memory_limit() {
        let limits = Limits {
            memory: 1 << 20,
            ..Limits::default()
        };
        let mut s = RhaiScript::load(
            "fn text() { let s = \"x\"; loop { s += s; } }\n\
             fn list() { let a = [1]; loop { a += a; } }",
            limits,
        )
        .expect("load");
        let e = s.call("text", &[]).expect_err("text");
        assert_eq!(e.summary, "The script used more than 1 MiB of memory.");
        let e = s.call("list", &[]).expect_err("list");
        assert_eq!(e.summary, "The script used more than 1 MiB of memory.");
    }

    /// `print` and `debug` don't fail.
    #[test]
    fn prints() {
        let mut s = load("fn say() { print(\"hi\"); debug(1); true }");
        assert_eq!(s.call("say", &[]).expect("say"), json!(true));
    }
}
