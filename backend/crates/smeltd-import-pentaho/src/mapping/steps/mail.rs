//! Converter of the `mail` task: server, sender, recipients, message and
//! the files of the previous task as attachments.

use serde_json::{Map, Value};

use super::files::{drop_flags, drop_texts};
use crate::convert::{Ctx, Finding};
use crate::report::{Code, Level};
use crate::{ids, vars, xml};

/// `mail`: SMTP server, addresses, subject and body. The password becomes
/// a `${secret:...}` reference named after the task.
pub fn mail(c: &mut Ctx<'_, '_>) {
    let Some(host) = c.trimmed("server") else {
        return c.give_up("it names no mail server.");
    };
    let Some(from) = c.trimmed("replyto") else {
        return c.give_up("it names no sender.");
    };
    if c.trimmed("use_auth")
        .is_some_and(|a| a.eq_ignore_ascii_case("oauth"))
    {
        return c.give_up("it logs in with OAuth.");
    }
    let to = addresses(c, "destination");
    if to.is_empty() {
        return c.give_up("it names no recipient.");
    }
    let srv = server(c, host);
    c.set("server", srv);
    let from = vars::rewrite(from);
    c.set(
        "from",
        match c.trimmed("replytoname") {
            Some(name) => format!("{} <{from}>", vars::rewrite(name)),
            None => from,
        },
    );
    c.set("to", to);
    for (tag, key) in [("destinationCc", "cc"), ("destinationBCc", "bcc")] {
        let list = addresses(c, tag);
        if !list.is_empty() {
            c.set(key, list);
        }
    }
    let reply = addresses(c, "replyToAddresses");
    match reply.as_slice() {
        [] => {}
        [one] => c.set("reply_to", one.clone()),
        [first, ..] => {
            c.changed(
                "replyToAddresses",
                "only the first reply address is kept",
                c.trimmed("replyToAddresses"),
            );
            c.set("reply_to", first.clone());
        }
    }
    c.set("subject", c.string("subject").unwrap_or_default());
    c.set("body", c.string("comment").unwrap_or_default());
    if c.flag("use_HTML") {
        c.set("html", true);
    }
    if c.flag("include_files") {
        c.set("attach_previous_files", true);
        if c.flag("zip_files") {
            c.dropped("zip_files", "the files are attached one by one.");
        }
    }
    if !c.flag("only_comment") {
        c.dropped(
            "only_comment",
            "the message holds only the body; run details are in the run report.",
        );
    }
    drop_flags(
        c,
        c.node,
        &["include_date", "use_Priority"],
        "it has no counterpart.",
    );
    drop_texts(
        c,
        c.node,
        &["contact_person", "contact_phone"],
        "it has no counterpart.",
    );
    if xml::child(c.node, "embeddedimages")
        .is_some_and(|e| xml::children(e, "embeddedimage").next().is_some())
    {
        c.dropped("embeddedimages", "images are not embedded in the body.");
    }
}

/// The `server` mapping: host, port, security and login.
fn server(c: &mut Ctx<'_, '_>, host: &str) -> Value {
    let mut m = Map::new();
    m.insert("host".into(), vars::rewrite(host).into());
    if let Some(p) = c.trimmed("port") {
        match p.parse::<u16>() {
            Ok(n) => {
                m.insert("port".into(), n.into());
            }
            Err(_) => c.changed(
                "port",
                "it is not a fixed port number, so the default port is used",
                Some(p),
            ),
        }
    }
    let security = if c.flag("use_secure_auth") {
        match c.trimmed("secureconnectiontype") {
            Some(t) if t.eq_ignore_ascii_case("tls") => "starttls",
            _ => "tls",
        }
    } else {
        "none"
    };
    m.insert("security".into(), security.into());
    let basic = c
        .trimmed("use_auth")
        .is_some_and(|a| a.eq_ignore_ascii_case("y") || a.eq_ignore_ascii_case("basic"));
    if basic {
        if let Some(u) = c.trimmed("auth_user") {
            m.insert("user".into(), vars::rewrite(u).into());
        }
        if c.text("auth_password").is_some_and(|p| !p.is_empty()) {
            let secret = format!("{}_MAIL_PASSWORD", ids::slug(&task_name(c)).to_uppercase());
            m.insert("password".into(), format!("${{secret:{secret}}}").into());
            c.findings.push(Finding {
                level: Level::Warning,
                code: Code::SecretReference,
                message: format!(
                    "The mail password was replaced by ${{secret:{secret}}}. Store it with: smeltd secret set {secret}"
                ),
                detail: None,
            });
        }
    }
    Value::Object(m)
}

/// Name of the entry, for naming its secret.
fn task_name(c: &Ctx<'_, '_>) -> String {
    c.trimmed("name").unwrap_or("mail").to_owned()
}

/// Space-separated addresses of `tag`, references rewritten.
fn addresses(c: &Ctx<'_, '_>, tag: &str) -> Vec<String> {
    c.text(tag)
        .map(|t| t.split_whitespace().map(vars::rewrite).collect())
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "mail_tests.rs"]
mod tests;
