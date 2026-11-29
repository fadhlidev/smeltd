//! JavaScript on QuickJS (`rquickjs`). Each script gets its own runtime
//! with only the language built-ins (no modules, promises or host
//! access) plus `console.log`/`warn`/`error`, which go to the run log.
//! Memory is capped by QuickJS's allocator limit; time by its interrupt
//! hook checking a deadline set before every call.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use rquickjs::context::intrinsic;
use rquickjs::prelude::{Coerced, Rest};
use rquickjs::{CaughtError, Context, Ctx, Function, Object, Runtime, Value};
use smeltd_core::Diagnostic;

use super::{Limits, too_big, too_slow};

/// Built-ins a script gets: the language, without promises. `Eval` is
/// what compiles the script itself; it reaches nothing outside.
type Builtins = (
    intrinsic::Eval,
    intrinsic::Date,
    intrinsic::RegExpCompiler,
    intrinsic::RegExp,
    intrinsic::Json,
    intrinsic::MapSet,
    intrinsic::TypedArrays,
);

/// When the running call must stop, and whether it was stopped for that.
#[derive(Default)]
struct Clock {
    /// End of the running call; `None` between calls.
    deadline: Mutex<Option<Instant>>,
    /// Set by the interrupt hook when it stopped a call.
    fired: AtomicBool,
}

impl Clock {
    /// Starts a call that may run until `limits.time` from now.
    fn start(&self, limits: Limits) {
        self.fired.store(false, Ordering::Relaxed);
        *self.deadline.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(Instant::now() + limits.time);
    }

    /// True (and remembered) once the running call is past its deadline.
    fn expired(&self) -> bool {
        let late = self
            .deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|d| Instant::now() >= d);
        if late {
            self.fired.store(true, Ordering::Relaxed);
        }
        late
    }
}

/// A loaded JavaScript script.
pub struct JsScript {
    /// Kept so the context's runtime lives as long as the script.
    _runtime: Runtime,
    /// The script's global scope.
    context: Context,
    /// Deadline of the running call.
    clock: Arc<Clock>,
    /// Limits every call runs under.
    limits: Limits,
}

impl JsScript {
    /// Makes a fresh runtime under `limits` and runs `source`'s top level.
    ///
    /// # Errors
    /// The script doesn't parse, throws or goes past `limits`.
    pub fn load(source: &str, limits: Limits) -> Result<Self, Diagnostic> {
        let runtime = Runtime::new().map_err(|e| {
            Diagnostic::error("Could not start JavaScript.").with_detail(e.to_string())
        })?;
        runtime.set_memory_limit(limits.memory);
        let clock = Arc::new(Clock::default());
        let hook = Arc::clone(&clock);
        runtime.set_interrupt_handler(Some(Box::new(move || hook.expired())));
        let context = Context::custom::<Builtins>(&runtime).map_err(|e| {
            Diagnostic::error("Could not start JavaScript.").with_detail(e.to_string())
        })?;
        let script = Self {
            _runtime: runtime,
            context,
            clock,
            limits,
        };
        script.clock.start(limits);
        script.context.with(|ctx| {
            add_console(&ctx)
                .map_err(|e| script.problem(&ctx, e, "Could not start JavaScript."))?;
            ctx.eval::<(), _>(source)
                .map_err(|e| script.problem(&ctx, e, "The script failed to load."))
        })?;
        Ok(script)
    }

    /// True when the script's global scope has a function `name`.
    pub fn has(&mut self, name: &str) -> bool {
        self.context.with(|ctx| {
            ctx.globals()
                .get::<_, Value>(name)
                .is_ok_and(|v| v.is_function())
        })
    }

    /// Calls global function `name` with `args` (passed as JSON) and gives
    /// back its result as JSON; `undefined` comes back as `null`.
    ///
    /// # Errors
    /// No such function, it throws, its result has no JSON form (e.g. a
    /// BigInt) or it goes past the limits.
    pub fn call(
        &mut self,
        name: &str,
        args: &[serde_json::Value],
    ) -> Result<serde_json::Value, Diagnostic> {
        self.clock.start(self.limits);
        self.context.with(|ctx| {
            let f = ctx
                .globals()
                .get::<_, Value>(name)
                .ok()
                .and_then(|v| v.into_function())
                .ok_or_else(|| {
                    Diagnostic::error(format!("The script has no function \"{name}\"."))
                })?;
            let failed = format!("The script's function \"{name}\" failed.");
            let mut values = Vec::with_capacity(args.len());
            for a in args {
                let v = ctx
                    .json_parse(a.to_string())
                    .map_err(|e| self.problem(&ctx, e, &failed))?;
                values.push(v);
            }
            let out: Value = call(&f, values).map_err(|e| self.problem(&ctx, e, &failed))?;
            let text = ctx
                .json_stringify(out)
                .map_err(|e| self.problem(&ctx, e, &failed))?;
            let Some(text) = text else {
                return Ok(serde_json::Value::Null);
            };
            let text = text
                .to_string()
                .map_err(|e| self.problem(&ctx, e, &failed))?;
            serde_json::from_str(&text).map_err(|e| {
                Diagnostic::error(format!("\"{name}\" returned a value with no JSON form."))
                    .with_detail(e.to_string())
            })
        })
    }

    /// The problem for `error` raised in `ctx`: over the time or memory
    /// limit, or `summary` with the exception's message and stack.
    fn problem(&self, ctx: &Ctx<'_>, error: rquickjs::Error, summary: &str) -> Diagnostic {
        if self.clock.fired.load(Ordering::Relaxed) {
            return too_slow(self.limits);
        }
        let caught = CaughtError::from_error(ctx, error);
        let shown = match &caught {
            CaughtError::Exception(e) => {
                let mut s = e.message().unwrap_or_default();
                if let Some(stack) = e.stack().filter(|s| !s.trim().is_empty()) {
                    s.push('\n');
                    s.push_str(stack.trim_end());
                }
                s
            }
            CaughtError::Value(v) => ctx
                .json_stringify(v.clone())
                .ok()
                .flatten()
                .and_then(|s| s.to_string().ok())
                .unwrap_or_else(|| format!("{v:?}")),
            CaughtError::Error(e) => e.to_string(),
        };
        // At the memory limit QuickJS can't even build the Error object and
        // throws `null` instead; a script's own `throw null` reads the same.
        let no_memory = matches!(caught, CaughtError::Error(rquickjs::Error::Allocation))
            || matches!(&caught, CaughtError::Value(v) if v.is_null())
            || shown.starts_with("out of memory");
        if no_memory {
            return too_big(self.limits);
        }
        Diagnostic::error(summary).with_detail(shown)
    }
}

/// Calls `f` with `args`.
fn call<'js>(f: &Function<'js>, args: Vec<Value<'js>>) -> rquickjs::Result<Value<'js>> {
    f.call((Rest(args),))
}

/// Adds `console.log`, `console.info`, `console.warn` and `console.error`,
/// writing their arguments (as text, space-separated) to the run log.
fn add_console(ctx: &Ctx<'_>) -> rquickjs::Result<()> {
    let console = Object::new(ctx.clone())?;
    console.set(
        "log",
        Function::new(ctx.clone(), |a: Rest<Coerced<String>>| {
            tracing::info!(target: "script", "{}", join(a));
        })?,
    )?;
    console.set(
        "info",
        Function::new(ctx.clone(), |a: Rest<Coerced<String>>| {
            tracing::info!(target: "script", "{}", join(a));
        })?,
    )?;
    console.set(
        "warn",
        Function::new(ctx.clone(), |a: Rest<Coerced<String>>| {
            tracing::warn!(target: "script", "{}", join(a));
        })?,
    )?;
    console.set(
        "error",
        Function::new(ctx.clone(), |a: Rest<Coerced<String>>| {
            tracing::error!(target: "script", "{}", join(a));
        })?,
    )?;
    ctx.globals().set("console", console)
}

/// Console arguments as one line.
fn join(args: Rest<Coerced<String>>) -> String {
    args.0
        .into_iter()
        .map(|a| a.0)
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    /// A script with the defaults.
    fn load(src: &str) -> JsScript {
        JsScript::load(src, Limits::default()).expect("load")
    }

    /// Values go in and out as JSON; state kept across calls.
    #[test]
    fn calls_functions_with_json() {
        let mut s = load(
            "let n = 0;\n\
             function count() { n += 1; return n; }\n\
             function shape(r) { return { name: r.name.toUpperCase(), tags: r.tags.length, \
             none: r.none, nested: [1, 2.5, true, null] }; }\n\
             function nothing() {}\n\
             function many(a, b, c) { return [a, b, c]; }",
        );
        assert_eq!(s.call("count", &[]).expect("1"), json!(1));
        assert_eq!(s.call("count", &[]).expect("2"), json!(2));
        assert_eq!(
            s.call(
                "shape",
                &[json!({"name": "ab", "tags": ["x", "y"], "none": null})]
            )
            .expect("shape"),
            json!({"name": "AB", "tags": 2, "none": null, "nested": [1, 2.5, true, null]})
        );
        assert_eq!(s.call("nothing", &[]).expect("undefined"), json!(null));
        assert_eq!(
            s.call("many", &[json!(1)]).expect("short"),
            json!([1, null, null])
        );
        assert!(s.has("count"));
        assert!(!s.has("n"), "not a function");
        assert!(!s.has("missing"));
    }

    /// Unknown functions, throws and values with no JSON form are problems
    /// naming the function and carrying the message.
    #[test]
    fn reports_failures() {
        let mut s = load(
            "function boom(x) { throw new Error('bad ' + x); }\n\
             function raw() { throw 'plain'; }\n\
             function big() { return 1n; }",
        );
        let e = s.call("nope", &[]).expect_err("missing");
        assert_eq!(e.summary, "The script has no function \"nope\".");
        let e = s.call("boom", &[json!(7)]).expect_err("throws");
        assert_eq!(e.summary, "The script's function \"boom\" failed.");
        assert!(
            e.detail.as_deref().is_some_and(|d| d.starts_with("bad 7")),
            "{e:?}"
        );
        let e = s.call("raw", &[]).expect_err("plain");
        assert_eq!(e.detail.as_deref(), Some("\"plain\""));
        let e = s.call("big", &[]).expect_err("bigint");
        assert_eq!(e.summary, "The script's function \"big\" failed.");
        assert!(e.detail.is_some_and(|d| d.contains("BigInt")));
    }

    /// Syntax errors and throws at the top level fail the load.
    #[test]
    fn load_failures() {
        let e = JsScript::load("function (", Limits::default())
            .err()
            .expect("syntax");
        assert_eq!(e.summary, "The script failed to load.");
        assert!(
            e.detail
                .as_deref()
                .is_some_and(|d| d.contains("function name expected")),
            "{e:?}"
        );
        let e = JsScript::load("throw new Error('top');", Limits::default())
            .err()
            .expect("throw");
        assert!(e.detail.is_some_and(|d| d.starts_with("top")));
    }

    /// No host access: no `eval`, modules, file or process objects.
    #[test]
    fn has_no_host_access() {
        let mut s = load(
            "function kinds() { return [typeof require, typeof process, \
             typeof std, typeof os, typeof fetch, typeof Promise, typeof JSON, typeof Map]; }",
        );
        assert_eq!(
            s.call("kinds", &[]).expect("kinds"),
            json!([
                "undefined",
                "undefined",
                "undefined",
                "undefined",
                "undefined",
                "undefined",
                "object",
                "function"
            ])
        );
        assert!(JsScript::load("import x from 'os';", Limits::default()).is_err());
    }

    /// Endless loops stop at the time limit, at load and in calls, and the
    /// script stays usable after.
    #[test]
    fn stops_at_the_time_limit() {
        let limits = Limits {
            time: Duration::from_millis(100),
            ..Limits::default()
        };
        let e = JsScript::load("for (;;) {}", limits).err().expect("load");
        assert_eq!(e.summary, "The script ran longer than 100ms.");
        let mut s = JsScript::load(
            "function spin() { for (;;) {} }\nfunction ok() { return 1; }",
            limits,
        )
        .expect("load");
        let e = s.call("spin", &[]).expect_err("spin");
        assert_eq!(e.summary, "The script ran longer than 100ms.");
        assert_eq!(s.call("ok", &[]).expect("after"), json!(1));
    }

    /// Growing past the memory limit stops the script.
    #[test]
    fn stops_at_the_memory_limit() {
        let limits = Limits {
            memory: 8 << 20,
            ..Limits::default()
        };
        let mut s = JsScript::load(
            "function grow() { const a = []; for (;;) { a.push('x'.repeat(1024)); } }",
            limits,
        )
        .expect("load");
        let e = s.call("grow", &[]).expect_err("grow");
        assert_eq!(e.summary, "The script used more than 8 MiB of memory.");
    }

    /// `console` methods take any values.
    #[test]
    fn console_logs() {
        let mut s = load(
            "function say() { console.log('a', 1, {x: 1}); console.info('i'); \
             console.warn('w'); console.error('e'); return true; }",
        );
        assert_eq!(s.call("say", &[]).expect("say"), json!(true));
    }

    /// The clock only fires once past its deadline.
    #[test]
    fn clock_fires_after_the_deadline() {
        let c = Clock::default();
        assert!(!c.expired(), "no call running");
        c.start(Limits {
            time: Duration::ZERO,
            ..Limits::default()
        });
        assert!(c.expired());
        assert!(c.fired.load(Ordering::Relaxed));
        c.start(Limits::default());
        assert!(!c.expired());
        assert!(!c.fired.load(Ordering::Relaxed));
    }
}
