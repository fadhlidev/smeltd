//! Unit tests of the mail task converter.

use serde_json::json;

use super::*;

/// Runs [`mail`] on an entry holding `body`; returns config, findings and
/// the give-up reason.
fn run(body: &str) -> (Value, Vec<(Code, String)>, Option<String>) {
    let text = format!("<entry><name>Notify Ops</name>{body}</entry>");
    let doc = crate::xml::parse("t", &text).expect("xml");
    let mut c = Ctx::new(doc.root_element());
    mail(&mut c);
    (
        serde_json::to_value(&c.config).expect("json"),
        c.findings
            .iter()
            .map(|f| (f.code, f.message.clone()))
            .collect(),
        c.abandoned.clone(),
    )
}

/// The smallest message that converts.
const BASE: &str = "<server>smtp.x</server><replyto>a@x</replyto>\
    <destination>b@x  c@x</destination><only_comment>Y</only_comment>";

/// Plain message: no login, no encryption.
#[test]
fn plain() {
    let (cfg, found, gave_up) = run(BASE);
    assert_eq!(gave_up, None);
    assert!(found.is_empty(), "{found:?}");
    assert_eq!(
        cfg,
        json!({
            "server": { "host": "smtp.x", "security": "none" },
            "from": "a@x",
            "to": ["b@x", "c@x"],
            "subject": "",
            "body": "",
        })
    );
}

/// Every setting that converts.
#[test]
fn full() {
    let (cfg, found, _) = run(&format!(
        "{BASE}<port>2525</port><replytoname>Ops</replytoname>\
         <destinationCc>d@x</destinationCc><destinationBCc>e@x</destinationBCc>\
         <replyToAddresses>r@x</replyToAddresses><subject>Run %%R%%</subject>\
         <comment>Done</comment><use_HTML>Y</use_HTML><include_files>Y</include_files>\
         <use_auth>Y</use_auth><auth_user>u</auth_user><auth_password>Encrypted 2be</auth_password>\
         <use_secure_auth>Y</use_secure_auth><secureconnectiontype>TLS</secureconnectiontype>"
    ));
    assert_eq!(
        cfg,
        json!({
            "server": {
                "host": "smtp.x", "port": 2525, "security": "starttls",
                "user": "u", "password": "${secret:NOTIFY_OPS_MAIL_PASSWORD}",
            },
            "from": "Ops <a@x>",
            "to": ["b@x", "c@x"],
            "cc": ["d@x"],
            "bcc": ["e@x"],
            "reply_to": "r@x",
            "subject": "Run ${R}",
            "body": "Done",
            "html": true,
            "attach_previous_files": true,
        })
    );
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, Code::SecretReference);
    assert!(
        found[0]
            .1
            .contains("smeltd secret set NOTIFY_OPS_MAIL_PASSWORD")
    );
}

/// SSL, basic login without password, bad port, several reply addresses.
#[test]
fn variants() {
    let (cfg, found, _) = run(&format!(
        "{BASE}<port>${{P}}</port><use_secure_auth>Y</use_secure_auth>\
         <secureconnectiontype>SSL</secureconnectiontype><use_auth>Basic</use_auth>\
         <auth_user>u</auth_user><replyToAddresses>r@x s@x</replyToAddresses>"
    ));
    assert_eq!(
        cfg["server"],
        json!({ "host": "smtp.x", "security": "tls", "user": "u" })
    );
    assert_eq!(cfg["reply_to"], "r@x");
    let codes: Vec<_> = found.iter().map(|f| f.0).collect();
    assert_eq!(codes, [Code::ChangedSetting, Code::ChangedSetting]);
    let (cfg, _, _) = run(&format!(
        "{BASE}<use_auth>No Auth</use_auth><auth_user>u</auth_user><auth_password>p</auth_password>"
    ));
    assert_eq!(
        cfg["server"],
        json!({ "host": "smtp.x", "security": "none" })
    );
}

/// Settings with no counterpart are reported.
#[test]
fn dropped() {
    let body = BASE.replace("<only_comment>Y</only_comment>", "");
    let (_, found, _) = run(&format!(
        "{body}<include_files>Y</include_files><zip_files>Y</zip_files>\
         <include_date>Y</include_date><use_Priority>Y</use_Priority>\
         <contact_person>p</contact_person><contact_phone>1</contact_phone>\
         <embeddedimages><embeddedimage><image_name>a</image_name></embeddedimage></embeddedimages>"
    ));
    assert_eq!(found.len(), 7, "{found:?}");
    assert!(found.iter().all(|f| f.0 == Code::DroppedSetting));
    let (_, found, _) = run(&format!("{BASE}<embeddedimages/>"));
    assert!(found.is_empty());
}

/// Missing server, sender or recipient, or OAuth login, gives up.
#[test]
fn gives_up() {
    assert!(
        run("<replyto>a</replyto><destination>b</destination>")
            .2
            .is_some()
    );
    assert!(
        run("<server>s</server><destination>b</destination>")
            .2
            .is_some()
    );
    assert!(run("<server>s</server><replyto>a</replyto>").2.is_some());
    assert!(
        run(&format!("{BASE}<use_auth>OAUTH</use_auth>"))
            .2
            .is_some_and(|w| w.contains("OAuth"))
    );
}

/// The secret is named after the entry, or `mail` when it has no name.
#[test]
fn secret_name() {
    let doc = crate::xml::parse("t", "<entry/>").expect("xml");
    let c = Ctx::new(doc.root_element());
    assert_eq!(task_name(&c), "mail");
}
