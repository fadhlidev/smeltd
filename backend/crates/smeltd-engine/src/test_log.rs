//! Log capture for tests. `tracing` caches which callsites are enabled for
//! the whole process, so per-test `set_default` subscribers race with tests on
//! other threads. Instead one global subscriber is installed once, and it
//! writes only while a test on the same thread is capturing.

use std::cell::{Cell, RefCell};
use std::sync::Once;

use tracing::Level;
use tracing::subscriber::Interest;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::DynFilterFn;
use tracing_subscriber::layer::SubscriberExt;

thread_local! {
    /// Most verbose level kept while capturing; `None` when not capturing.
    static LEVEL: Cell<Option<Level>> = const { Cell::new(None) };
    /// JSON lines written while capturing.
    static BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writer into this thread's [`BUF`].
struct ThreadBuf;

impl std::io::Write for ThreadBuf {
    /// Appends to the thread's buffer.
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        BUF.with(|buf| buf.borrow_mut().extend_from_slice(b));
        Ok(b.len())
    }

    /// Nothing buffered here.
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Installs the global subscriber once.
fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let layer = tracing_subscriber::fmt::layer()
            .json()
            .with_writer(|| ThreadBuf)
            // Asked on every event, never cached: capture is per thread.
            .with_filter(
                DynFilterFn::new(|meta, _| {
                    LEVEL.with(|l| l.get().is_some_and(|max| *meta.level() <= max))
                })
                .with_callsite_filter(|_| Interest::sometimes()),
            );
        let subscriber = tracing_subscriber::registry().with(layer);
        // Another global subscriber would mean logs land elsewhere: fail loudly.
        tracing::subscriber::set_global_default(subscriber).expect("one test subscriber");
    });
}

/// Runs `f` (on this thread, e.g. a current-thread runtime) and returns its
/// result plus every log line at `level` or above, parsed from JSON.
pub fn capture<T>(level: Level, f: impl FnOnce() -> T) -> (T, Vec<serde_json::Value>) {
    install();
    BUF.with(|b| b.borrow_mut().clear());
    LEVEL.with(|l| l.set(Some(level)));
    let out = f();
    LEVEL.with(|l| l.set(None));
    let text = BUF.with(|b| String::from_utf8(std::mem::take(&mut *b.borrow_mut())));
    let lines = text
        .expect("utf8 logs")
        .lines()
        .map(|l| serde_json::from_str(l).expect("json line"))
        .collect();
    (out, lines)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lines below the level and lines outside a capture are dropped.
    #[test]
    fn keeps_captured_levels() {
        tracing::info!("before");
        let ((), lines) = capture(Level::INFO, || {
            tracing::debug!("hidden");
            tracing::warn!(n = 1, "kept");
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert_eq!(lines[0]["fields"]["message"], "kept");
        assert!(capture(Level::TRACE, || ()).1.is_empty());
    }
}
