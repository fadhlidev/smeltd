//! Python, as a child process speaking JSON lines. A small shim (only the
//! standard library) runs the script's top level, then answers one call
//! per line on stdin with one line on stdout; anything the script prints
//! goes to stderr and on to the run log. The process runs with Python's
//! isolated mode and without `SMELTD_*` variables (so no secrets), in its
//! own process group, killed when the script is dropped or a call runs too
//! long. Memory is capped with an address-space limit where the OS has one.
//!
//! Python is not sandboxed: it can do what the user running smeltd can.

use std::process::Stdio;
use std::time::Duration;

use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop};
use serde::Deserialize;
use serde_json::json;
use smeltd_core::Diagnostic;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{ChildStdin, ChildStdout};

use super::{Limits, too_big, too_slow};

/// The shim the child runs.
const SHIM: &str = include_str!("shim.py");

/// Longest Python may take to start, apart from the script's own limits.
const STARTUP: Duration = Duration::from_secs(30);

/// Variable naming the Python program (default `python3`).
pub const PYTHON_VAR: &str = "SMELTD_PYTHON";

/// One answer from the shim.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Reply {
    /// The call worked; for a load, the names of the script's functions.
    Ok {
        /// What it returned.
        ok: serde_json::Value,
    },
    /// It failed.
    Failed {
        /// `raised`, `memory` or `nojson`.
        error: String,
        /// The exception, one line.
        message: String,
        /// The full traceback, when there is one.
        #[serde(default)]
        trace: Option<String>,
    },
}

/// A loaded Python script: its process and the pipes to it.
pub struct PyScript {
    /// The process (group); killed when dropped.
    child: Box<dyn ChildWrapper>,
    /// Where calls go.
    stdin: ChildStdin,
    /// Where answers come from.
    stdout: Lines<BufReader<ChildStdout>>,
    /// Names of the script's functions.
    functions: Vec<String>,
    /// Limits every call runs under.
    limits: Limits,
    /// Set once the process had to be stopped; no more calls then.
    dead: Option<Diagnostic>,
}

impl Drop for PyScript {
    /// Kills the whole process group.
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

impl PyScript {
    /// Starts Python (`$SMELTD_PYTHON`, else `python3`) and runs `source`'s
    /// top level in it.
    ///
    /// # Errors
    /// Python can't start, or the script doesn't compile, raises or goes
    /// past `limits`.
    pub async fn load(source: &str, limits: Limits) -> Result<Self, Diagnostic> {
        let program = std::env::var(PYTHON_VAR).unwrap_or_else(|_| "python3".to_owned());
        Self::start(&program, source, limits).await
    }

    /// [`PyScript::load`] with `program` as Python.
    ///
    /// # Errors
    /// See [`PyScript::load`].
    async fn start(program: &str, source: &str, limits: Limits) -> Result<Self, Diagnostic> {
        let mut cmd = CommandWrap::with_new(program, |c| {
            c.args(["-I", "-u", "-c", SHIM])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            for (k, _) in std::env::vars_os() {
                if k.to_string_lossy().starts_with("SMELTD_") {
                    c.env_remove(k);
                }
            }
        });
        #[cfg(unix)]
        cmd.wrap(process_wrap::tokio::ProcessGroup::leader());
        #[cfg(windows)]
        cmd.wrap(process_wrap::tokio::JobObject);
        cmd.wrap(KillOnDrop);
        let mut child = cmd.spawn().map_err(|e| {
            Diagnostic::error(format!(
                "Could not start Python (\"{program}\"); set {PYTHON_VAR} to its path."
            ))
            .with_detail(e.to_string())
        })?;
        let (Some(stdin), Some(stdout), Some(stderr)) = (
            child.stdin().take(),
            child.stdout().take(),
            child.stderr().take(),
        ) else {
            return Err(Diagnostic::error("Could not start Python."));
        };
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::info!(target: "script", "{line}");
            }
        });
        let mut script = Self {
            child,
            stdin,
            stdout: BufReader::new(stdout).lines(),
            functions: Vec::new(),
            limits,
            dead: None,
        };
        script.ready().await?;
        let names = script
            .ask(
                &json!({"load": source, "memory": limits.memory}),
                "The script failed to load.",
            )
            .await?;
        script.functions = serde_json::from_value(names).unwrap_or_default();
        Ok(script)
    }

    /// Waits (up to [`STARTUP`]) for the shim's first line, so starting
    /// Python doesn't count against the script's time limit.
    ///
    /// # Errors
    /// Python ends, answers something else or takes too long to start.
    async fn ready(&mut self) -> Result<(), Diagnostic> {
        let first = tokio::time::timeout(STARTUP, self.stdout.next_line()).await;
        match first {
            Ok(Ok(Some(l))) if l == r#"{"ok": "ready"}"# => Ok(()),
            Ok(Ok(Some(l))) => Err(self
                .kill(Diagnostic::error("Python answered something unexpected.").with_detail(l))),
            Ok(Ok(None)) => Err(self.kill(Diagnostic::error("Python stopped unexpectedly."))),
            Ok(Err(e)) => Err(self.kill(
                Diagnostic::error("Python stopped unexpectedly.").with_detail(e.to_string()),
            )),
            Err(_) => Err(self.kill(Diagnostic::error(format!(
                "Python took longer than {} to start.",
                super::humanize(STARTUP)
            )))),
        }
    }

    /// True when the script defines a function `name`.
    pub fn has(&self, name: &str) -> bool {
        self.functions.iter().any(|f| f == name)
    }

    /// Calls function `name` with `args` and gives back its result.
    ///
    /// # Errors
    /// No such function, it raises, its result isn't JSON, it goes past the
    /// limits, or the process was stopped by an earlier call.
    pub async fn call(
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
        self.ask(&json!({"call": name, "args": args}), &failed)
            .await
            .map_err(|e| {
                if e.summary.contains("no JSON form") {
                    Diagnostic::error(format!("\"{name}\" returned a value with no JSON form."))
                        .with_detail(e.detail.unwrap_or_default())
                } else {
                    e
                }
            })
    }

    /// Sends `message`, waits (up to the time limit) for the answer and
    /// turns a failed one into a problem with `summary`.
    ///
    /// # Errors
    /// The answer is a failure, or the process ended, broke the protocol or
    /// ran too long (it is then killed, and every later call fails).
    async fn ask(
        &mut self,
        message: &serde_json::Value,
        summary: &str,
    ) -> Result<serde_json::Value, Diagnostic> {
        if let Some(d) = &self.dead {
            return Err(d.clone());
        }
        let mut line = message.to_string();
        line.push('\n');
        let exchange = async {
            self.stdin.write_all(line.as_bytes()).await?;
            self.stdin.flush().await?;
            self.stdout.next_line().await
        };
        let answer = match tokio::time::timeout(self.limits.time, exchange).await {
            Err(_) => Err(too_slow(self.limits)),
            Ok(Ok(Some(a))) => Ok(a),
            Ok(Ok(None)) => Err(Diagnostic::error("Python stopped unexpectedly.")),
            Ok(Err(e)) => {
                Err(Diagnostic::error("Python stopped unexpectedly.").with_detail(e.to_string()))
            }
        };
        let answer = answer.map_err(|d| self.kill(d))?;
        let reply: Reply = serde_json::from_str(&answer).map_err(|e| {
            self.kill(
                Diagnostic::error("Python answered something unexpected.")
                    .with_detail(format!("{e}: {answer}")),
            )
        })?;
        match reply {
            Reply::Ok { ok } => Ok(ok),
            Reply::Failed { error, .. } if error == "memory" => Err(too_big(self.limits)),
            Reply::Failed { error, message, .. } if error == "nojson" => {
                Err(Diagnostic::error("The result has no JSON form.").with_detail(message))
            }
            Reply::Failed { message, trace, .. } => {
                Err(Diagnostic::error(summary).with_detail(trace.unwrap_or(message)))
            }
        }
    }

    /// Kills the process and keeps `problem` as the answer to every later
    /// call.
    fn kill(&mut self, problem: Diagnostic) -> Diagnostic {
        let _ = self.child.start_kill();
        self.dead = Some(problem.clone());
        problem
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    /// A script with the defaults.
    async fn load(src: &str) -> PyScript {
        PyScript::load(src, Limits::default()).await.expect("load")
    }

    /// Values go in and out as JSON; state kept across calls; prints don't
    /// mix with answers.
    #[tokio::test]
    async fn calls_functions_with_json() {
        let mut s = load(
            "n = 0\n\
             def count():\n    global n\n    n += 1\n    print('counted', n)\n    return n\n\
             def shape(r):\n    return {'name': r['name'].upper(), 'tags': len(r['tags']), \
             'none': r['none'], 'nested': [1, 2.5, True, None]}\n\
             def nothing():\n    pass\n",
        )
        .await;
        assert_eq!(s.call("count", &[]).await.expect("1"), json!(1));
        assert_eq!(s.call("count", &[]).await.expect("2"), json!(2));
        assert_eq!(
            s.call(
                "shape",
                &[json!({"name": "ab", "tags": ["x", "y"], "none": null})]
            )
            .await
            .expect("shape"),
            json!({"name": "AB", "tags": 2, "none": null, "nested": [1, 2.5, true, null]})
        );
        assert_eq!(s.call("nothing", &[]).await.expect("none"), json!(null));
        assert!(s.has("count"));
        assert!(!s.has("n"));
    }

    /// Unknown functions, raises and values with no JSON form are problems
    /// naming the function; the process stays usable.
    #[tokio::test]
    async fn reports_failures() {
        let mut s = load(
            "def boom(x):\n    raise ValueError(f'bad {x}')\n\
             def odd():\n    return {1, 2}\n\
             def nan():\n    return float('nan')\n\
             def ok():\n    return 1\n",
        )
        .await;
        let e = s.call("nope", &[]).await.expect_err("missing");
        assert_eq!(e.summary, "The script has no function \"nope\".");
        let e = s.call("boom", &[json!(7)]).await.expect_err("raises");
        assert_eq!(e.summary, "The script's function \"boom\" failed.");
        assert!(e.detail.is_some_and(|d| d.contains("ValueError: bad 7")));
        let e = s.call("odd", &[]).await.expect_err("set");
        assert_eq!(e.summary, "\"odd\" returned a value with no JSON form.");
        let e = s.call("nan", &[]).await.expect_err("nan");
        assert_eq!(e.summary, "\"nan\" returned a value with no JSON form.");
        assert_eq!(s.call("ok", &[]).await.expect("after"), json!(1));
    }

    /// Syntax errors and raises at the top level fail the load; a missing
    /// Python is named.
    #[tokio::test]
    async fn load_failures() {
        let e = PyScript::load("def (", Limits::default())
            .await
            .err()
            .expect("syntax");
        assert_eq!(e.summary, "The script failed to load.");
        assert!(e.detail.is_some_and(|d| d.contains("SyntaxError")));
        let e = PyScript::load("raise RuntimeError('top')", Limits::default())
            .await
            .err()
            .expect("raise");
        assert!(e.detail.is_some_and(|d| d.contains("RuntimeError: top")));
        let e = PyScript::start("/nonexistent/python", "", Limits::default())
            .await
            .err()
            .expect("no python");
        assert_eq!(
            e.summary,
            "Could not start Python (\"/nonexistent/python\"); set SMELTD_PYTHON to its path."
        );
    }

    /// A process that dies or answers garbage fails, and so does every
    /// later call.
    #[tokio::test]
    async fn broken_processes() {
        let mut s = load("import os\ndef die():\n    os._exit(3)\ndef ok():\n    return 1\n").await;
        let e = s.call("die", &[]).await.expect_err("died");
        assert_eq!(e.summary, "Python stopped unexpectedly.");
        let e = s.call("ok", &[]).await.expect_err("dead");
        assert_eq!(e.summary, "Python stopped unexpectedly.");
        let mut s = load(
            "import __main__\ndef garble():\n    __main__.out.write('garbage\\n')\n    __main__.out.flush()\n",
        )
        .await;
        let e = s.call("garble", &[]).await.expect_err("garbage");
        assert_eq!(e.summary, "Python answered something unexpected.");
        assert!(e.detail.is_some_and(|d| d.ends_with("garbage")));
        let e = PyScript::start("sh", "", Limits::default())
            .await
            .err()
            .expect("not python");
        assert!(
            e.summary == "Python answered something unexpected."
                || e.summary == "Python stopped unexpectedly.",
            "{e:?}"
        );
    }

    /// Endless loops stop at the time limit; the process is killed and
    /// later calls say so.
    #[tokio::test]
    async fn stops_at_the_time_limit() {
        let limits = Limits {
            time: Duration::from_millis(500),
            ..Limits::default()
        };
        let e = PyScript::load("while True: pass", limits)
            .await
            .err()
            .expect("load");
        assert_eq!(e.summary, "The script ran longer than 500ms.");
        let mut s = PyScript::load("def spin():\n    while True: pass\n", limits)
            .await
            .expect("load");
        let e = s.call("spin", &[]).await.expect_err("spin");
        assert_eq!(e.summary, "The script ran longer than 500ms.");
        let e = s.call("spin", &[]).await.expect_err("dead");
        assert_eq!(e.summary, "The script ran longer than 500ms.");
    }

    /// Growing past the memory limit stops the call, not the process.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn stops_at_the_memory_limit() {
        let limits = Limits {
            memory: 64 << 20,
            ..Limits::default()
        };
        let mut s = PyScript::load(
            "def grow():\n    a = []\n    while True:\n        a.append(bytearray(1 << 20))\n\
             def ok():\n    return 1\n",
            limits,
        )
        .await
        .expect("load");
        let e = s.call("grow", &[]).await.expect_err("grow");
        assert_eq!(e.summary, "The script used more than 64 MiB of memory.");
        assert_eq!(s.call("ok", &[]).await.expect("after"), json!(1));
    }
}
