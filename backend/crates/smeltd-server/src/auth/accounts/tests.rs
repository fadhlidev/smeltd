//! Tests of the users file: names, passwords, tokens and the file itself.

use super::*;

/// A path in a fresh folder for one test.
fn file(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-accounts-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir.join("sub").join("users.json")
}

/// Accounts holding user `ana` with password `correct horse`.
fn with_ana() -> Accounts {
    let mut a = Accounts::default();
    a.add_user("ana", "correct horse", Role::Editor)
        .expect("add");
    a
}

/// Names: letters, digits, `_-.@`, 1 to 64 long, not starting with `-`.
#[test]
fn user_names() {
    for ok in ["a", "ana_b", "ana.b@example.com", "A-1", &"x".repeat(64)] {
        assert!(is_user_name(ok), "{ok}");
    }
    for bad in ["", "-ana", "ana b", "ana/b", "añа", &"x".repeat(65)] {
        assert!(!is_user_name(bad), "{bad}");
    }
}

/// The right password finds the user; a wrong one or an unknown name
/// finds no one. The file keeps an argon2id hash, never the password.
#[test]
fn passwords_check() {
    let a = with_ana();
    assert_eq!(
        a.check_password("ana", "correct horse")
            .map(|u| u.name.as_str()),
        Some("ana")
    );
    assert!(a.check_password("ana", "wrong horse").is_none());
    assert!(a.check_password("bob", "correct horse").is_none());
    let stored = &a.user("ana").expect("ana").password;
    assert!(stored.starts_with("$argon2id$"), "{stored}");
    assert!(!stored.contains("correct horse"));
}

/// Adding refuses bad names, taken names and short passwords.
#[test]
fn add_user_refuses() {
    let mut a = with_ana();
    assert!(matches!(
        a.add_user("ana", "another one", Role::Editor),
        Err(AccountsError::UserExists(_))
    ));
    assert!(matches!(
        a.add_user("-x", "another one", Role::Editor),
        Err(AccountsError::BadName(_))
    ));
    assert!(matches!(
        a.add_user("bob", "short", Role::Editor),
        Err(AccountsError::ShortPassword)
    ));
    assert_eq!(a.users().len(), 1);
    assert!(!a.is_empty());
    assert!(Accounts::default().is_empty());
}

/// A new password replaces the old one; unknown users and short passwords fail.
#[test]
fn set_password() {
    let mut a = with_ana();
    a.set_password("ana", "battery staple").expect("set");
    assert!(a.check_password("ana", "correct horse").is_none());
    assert!(a.check_password("ana", "battery staple").is_some());
    assert!(matches!(
        a.set_password("bob", "battery staple"),
        Err(AccountsError::NoUser(_))
    ));
    assert!(matches!(
        a.set_password("ana", "x"),
        Err(AccountsError::ShortPassword)
    ));
}

/// Tokens act as their user, are found by their secret only, and go away
/// with the user or on removal.
#[test]
fn tokens() {
    let mut a = with_ana();
    a.add_user("bob", "bob password", Role::Editor)
        .expect("bob");
    let (made, secret) = a.add_token("ana", " ci ").expect("token");
    assert!(secret.starts_with(TOKEN_PREFIX), "{secret}");
    assert_eq!(made.name, "ci");
    assert_eq!(made.hash, digest(&secret));
    assert!(!made.hash.contains(&secret));
    assert_eq!(a.token(&secret).map(|t| t.user.as_str()), Some("ana"));
    assert!(a.token("smeltd_nope").is_none());
    let (_, other) = a.add_token("bob", "bob ci").expect("bob token");
    assert_ne!(secret, other);
    assert_eq!(a.tokens(Some("ana")).len(), 1);
    assert_eq!(a.tokens(None).len(), 2);

    assert!(matches!(
        a.add_token("zed", "x"),
        Err(AccountsError::NoUser(_))
    ));
    assert!(matches!(
        a.add_token("ana", "  "),
        Err(AccountsError::NoTokenName)
    ));
    // Someone else's token can't be removed as that user.
    assert!(matches!(
        a.remove_token(&made.id, Some("bob")),
        Err(AccountsError::NoToken(_))
    ));
    a.remove_token(&made.id, Some("ana")).expect("remove");
    assert!(a.token(&secret).is_none());

    a.remove_user("bob").expect("rm bob");
    assert!(a.token(&other).is_none());
    assert!(a.tokens(None).is_empty());
    assert!(matches!(
        a.remove_user("bob"),
        Err(AccountsError::NoUser(_))
    ));
}

/// A token of a user removed by hand from the file finds no one.
#[test]
fn token_of_gone_user() {
    let mut a = with_ana();
    let (_, secret) = a.add_token("ana", "ci").expect("token");
    a.users.clear();
    assert!(a.token(&secret).is_none());
}

/// Saved and opened again it is the same; a missing file holds no one.
#[test]
fn file_round_trip() {
    let path = file("round");
    assert!(Accounts::open(&path).expect("missing").is_empty());
    let mut a = with_ana();
    a.add_token("ana", "ci").expect("token");
    a.save(&path).expect("save");
    let back = Accounts::open(&path).expect("open");
    assert_eq!(back.users(), a.users());
    assert_eq!(back.tokens(None), a.tokens(None));
    assert_eq!(back.version, VERSION);
    assert!(!path.with_extension("json.tmp").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).expect("meta").permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

/// Broken files, newer versions and unreadable paths are errors naming the file.
#[test]
fn bad_files() {
    let path = file("bad");
    std::fs::create_dir_all(path.parent().expect("dir")).expect("dir");
    std::fs::write(&path, "{ nope").expect("write");
    let e = Accounts::open(&path).expect_err("broken");
    assert!(matches!(e, AccountsError::BadFile(..)), "{e}");
    std::fs::write(&path, r#"{"version": 99}"#).expect("write");
    let e = Accounts::open(&path).expect_err("newer");
    assert!(e.to_string().contains("version 99"), "{e}");
    // A folder where the file should be.
    let dir = file("dir");
    std::fs::create_dir_all(&dir).expect("dir");
    assert!(matches!(Accounts::open(&dir), Err(AccountsError::Io(..))));
    assert!(matches!(with_ana().save(&dir), Err(AccountsError::Io(..))));
}

/// The default file lives in the config folder.
#[test]
fn default_location() {
    assert!(default_file().ends_with("smeltd/users.json"));
}

/// Secrets are random and URL-safe; digests are SHA-256 hex.
#[test]
fn secrets_and_digests() {
    let a = new_secret("p_").expect("a");
    let b = new_secret("p_").expect("b");
    assert_ne!(a, b);
    assert_eq!(a.len(), 2 + 43);
    assert!(
        a[2..]
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    );
    assert_eq!(
        digest("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

/// The first user is an admin whatever was asked; later ones get their role.
#[test]
fn first_user_is_admin() {
    let mut a = Accounts::default();
    a.add_user("ana", "correct horse", Role::Viewer)
        .expect("ana");
    a.add_user("bob", "bob password", Role::Viewer)
        .expect("bob");
    assert_eq!(a.user("ana").map(|u| u.role), Some(Role::Admin));
    assert_eq!(a.user("bob").map(|u| u.role), Some(Role::Viewer));
}

/// The last admin can't be demoted or removed while other users exist,
/// but can be once another admin exists, and the last user can go.
#[test]
fn keeps_an_admin() {
    let mut a = with_ana();
    a.add_user("bob", "bob password", Role::Editor)
        .expect("bob");
    let e = a.set_role("ana", Role::Editor).expect_err("last admin");
    assert!(matches!(e, AccountsError::LastAdmin(_)), "{e}");
    assert!(e.to_string().contains("ana"));
    assert!(matches!(
        a.remove_user("ana"),
        Err(AccountsError::LastAdmin(_))
    ));
    a.set_role("ana", Role::Admin).expect("still admin");
    assert!(matches!(
        a.set_role("zed", Role::Admin),
        Err(AccountsError::NoUser(_))
    ));

    a.set_role("bob", Role::Admin).expect("promote");
    a.set_role("ana", Role::Viewer).expect("demote");
    assert_eq!(a.user("ana").map(|u| u.role), Some(Role::Viewer));
    a.remove_user("ana").expect("rm ana");
    a.remove_user("bob").expect("rm last user");
    assert!(a.is_empty());
}

/// Roles order, print and parse as their names; a file without roles
/// reads as viewers.
#[test]
fn roles() {
    assert!(Role::Viewer < Role::Editor && Role::Editor < Role::Admin);
    for r in [Role::Viewer, Role::Editor, Role::Admin] {
        assert_eq!(r.to_string().parse::<Role>(), Ok(r));
        assert_eq!(serde_json::to_value(r).expect("json"), r.as_str());
    }
    assert!("root".parse::<Role>().expect_err("bad").contains("root"));
    let old: User =
        serde_json::from_str(r#"{"name":"x","password":"h","created":"t"}"#).expect("old");
    assert_eq!(old.role, Role::Viewer);
}

/// Debug output of a user leaves the password hash out.
#[test]
fn debug_hides_hash() {
    let a = with_ana();
    let shown = format!("{:?}", a.user("ana").expect("ana"));
    assert!(
        shown.contains("ana") && !shown.contains("argon2"),
        "{shown}"
    );
}

/// Error messages never carry the password.
#[test]
fn errors_hide_passwords() {
    let mut a = Accounts::default();
    let e = a
        .add_user("ana", "secret7", Role::Editor)
        .expect_err("short");
    assert!(!e.to_string().contains("secret7"));
}
