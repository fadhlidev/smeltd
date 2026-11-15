//! Graceful shutdown trigger for [`crate::serve`].

/// Resolves on the first Ctrl-C (SIGINT) or, on Unix, SIGTERM (sent by
/// `podman stop`, `docker stop` and Kubernetes). If a handler can't be installed,
/// that branch just never fires instead of crashing the server.
pub async fn signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { () = ctrl_c => {}, () = term => {} }
    tracing::info!("shutdown signal received");
}
