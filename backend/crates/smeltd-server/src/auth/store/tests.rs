//! Tests of the server's users view: reading again, sessions and tokens.

use super::*;
use crate::auth::accounts::Role;

/// An [`Auth`] over a users file in a fresh folder, holding `ana`
/// (password `correct horse`) unless `empty`.
fn auth(name: &str, empty: bool) -> Auth {
    let dir = std::env::temp_dir().join(format!("smeltd-auth-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let path = dir.join("users.json");
    if !empty {
        let mut a = Accounts::default();
        a.add_user("ana", "correct horse", Role::Editor)
            .expect("ana");
        a.save(&path).expect("save");
    }
    Auth::new(path)
}

/// Without users nothing needs signing in; with one, it does.
#[tokio::test]
async fn enabled_with_users() {
    let a = auth("enabled", true);
    assert!(!a.enabled().expect("read"));
    a.change(|acc| acc.add_user("bob", "bob password", Role::Editor))
        .await
        .expect("add");
    assert!(a.enabled().expect("read"));
    assert!(a.path().ends_with("users.json"));
}

/// Signing in gives a session token that names the user until signed out.
#[tokio::test]
async fn sessions() {
    let a = auth("sessions", false);
    let wrong = a.sign_in("ana".into(), "wrong horse".into()).await;
    assert!(wrong.expect("read").is_none());
    let nobody = a.sign_in("zed".into(), "correct horse".into()).await;
    assert!(nobody.expect("read").is_none());

    let (token, expires) = a
        .sign_in("ana".into(), "correct horse".into())
        .await
        .expect("read")
        .expect("signed in");
    assert!(token.starts_with(SESSION_PREFIX), "{token}");
    assert!(expires > SystemTime::now() + SESSION_TTL - Duration::from_secs(60));
    let caller = a.caller(&token).expect("read").expect("caller");
    assert_eq!(
        caller,
        Caller {
            user: "ana".into(),
            role: Role::Admin,
            via: Via::Session,
            groups: Vec::new(),
        }
    );
    assert!(a.caller("smeltd-session_nope").expect("read").is_none());

    assert!(a.sign_out(&token));
    assert!(!a.sign_out(&token));
    assert!(a.caller(&token).expect("read").is_none());
}

/// A new password or removing the user ends their sessions.
#[tokio::test]
async fn sessions_end_with_password() {
    let a = auth("password", false);
    let sign_in = || a.sign_in("ana".into(), "correct horse".into());
    let (first, _) = sign_in().await.expect("read").expect("in");
    a.change(|acc| acc.set_password("ana", "correct horse"))
        .await
        .expect("set");
    assert!(
        a.caller(&first).expect("read").is_none(),
        "same text, new salt"
    );

    let (second, _) = sign_in().await.expect("read").expect("in");
    a.change(|acc| acc.remove_user("ana")).await.expect("rm");
    assert!(a.caller(&second).expect("read").is_none());
}

/// An expired session names no one and is dropped.
#[tokio::test]
async fn sessions_expire() {
    let a = auth("expire", false);
    let (token, _) = a
        .sign_in("ana".into(), "correct horse".into())
        .await
        .expect("read")
        .expect("in");
    for s in a.sessions.lock().expect("lock").values_mut() {
        s.expires = Instant::now();
    }
    assert!(a.caller(&token).expect("read").is_none());
    assert!(a.sessions.lock().expect("lock").is_empty());
}

/// API tokens name their user too.
#[tokio::test]
async fn api_tokens() {
    let a = auth("tokens", false);
    let (_, secret) = a
        .change(|acc| acc.add_token("ana", "ci"))
        .await
        .expect("token");
    let caller = a.caller(&secret).expect("read").expect("caller");
    assert_eq!(
        caller,
        Caller {
            user: "ana".into(),
            role: Role::Admin,
            via: Via::Token,
            groups: Vec::new(),
        }
    );
}

/// A role change is seen by sessions already going.
#[tokio::test]
async fn role_changes_apply_at_once() {
    let a = auth("role", false);
    a.change(|acc| acc.add_user("bob", "bob password", Role::Editor))
        .await
        .expect("bob");
    let (token, _) = a
        .sign_in("bob".into(), "bob password".into())
        .await
        .expect("read")
        .expect("in");
    a.change(|acc| acc.set_role("bob", Role::Viewer))
        .await
        .expect("role");
    assert_eq!(
        a.caller(&token).expect("read").map(|c| c.role),
        Some(Role::Viewer)
    );
}

/// Changes made by another process (`smeltd user`) are seen at once, and
/// a deleted file means no users.
#[tokio::test]
async fn reads_changes_from_disk() {
    let a = auth("disk", false);
    assert_eq!(a.accounts().expect("read").users().len(), 1);
    let mut other = Accounts::open(a.path()).expect("open");
    other
        .add_user("bob", "bob password", Role::Editor)
        .expect("bob");
    // Make sure the modification time moves even on coarse clocks.
    std::thread::sleep(Duration::from_millis(20));
    other.save(a.path()).expect("save");
    let f = std::fs::File::options()
        .append(true)
        .open(a.path())
        .expect("open");
    f.set_modified(SystemTime::now() + Duration::from_secs(5))
        .expect("touch");
    assert_eq!(a.accounts().expect("read").users().len(), 2);
    std::fs::remove_file(a.path()).expect("rm");
    assert!(!a.enabled().expect("read"));
}

/// A broken file is an error, for reads and for changes.
#[tokio::test]
async fn broken_file() {
    let a = auth("broken", false);
    std::fs::write(a.path(), "nope").expect("write");
    let f = std::fs::File::options()
        .append(true)
        .open(a.path())
        .expect("open");
    f.set_modified(SystemTime::now() + Duration::from_secs(5))
        .expect("touch");
    assert!(a.accounts().is_err());
    assert!(a.caller("x").is_err());
    assert!(a.change(|_| Ok(())).await.is_err());
}
