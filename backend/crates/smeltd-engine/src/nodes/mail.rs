//! `mail` pipeline node: sends one SMTP email per incoming record using fields
//! for recipient, subject, and body (composing [`crate::tasks::send_mail`]).
//!
//! ```yaml
//! - id: send_alert
//!   type: mail
//!   server:
//!     host: smtp.example.com
//!     port: 587
//!   from: etl@example.com
//!   to_field: recipient
//!   subject_field: subject
//!   body_field: body
//! ```

use arrow_cast::display::array_value_to_string;
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

use crate::pipeline::{Node, NodeFuture, NodeIo};
use crate::registry::{Category, NodeSpec};
use crate::tasks::{MailConfig, SmtpServer, send_mail};

/// `mail` pipeline node type marker.
pub struct MailNode;

/// Config of [`MailNode`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MailNodeConfig {
    /// SMTP server settings.
    pub server: SmtpServer,
    /// Sender address (`Name <addr>` or `addr`).
    pub from: String,
    /// Input column containing the recipient email address.
    pub to_field: String,
    /// Input column containing the subject line.
    pub subject_field: String,
    /// Input column containing the email body.
    pub body_field: String,
    /// Send body as HTML when `true` (default `false`).
    #[serde(default)]
    pub html: bool,
}

impl NodeSpec for MailNode {
    const TYPE: &'static str = "mail";
    const CATEGORY: Category = Category::Utility;
    const ICON: &'static str = "mail";
    type Config = MailNodeConfig;
    const DESCRIPTION: &'static str =
        "Sends an SMTP email for each incoming record using recipient, subject, and body columns.";
    const EXAMPLE: &'static str = r#"- id: send_alert
  type: mail
  server:
    host: smtp.example.com
    port: 587
  from: etl@example.com
  to_field: recipient
  subject_field: subject
  body_field: body
"#;

    /// Validates non-blank SMTP host and column names.
    fn build(config: Self::Config) -> Result<Box<dyn Node>, Diagnostic> {
        if config.server.host.trim().is_empty() {
            return Err(Diagnostic::error("`server.host` must not be blank.")
                .at_path(KeyPath::root().key("server").key("host")));
        }
        for (k, v) in [
            ("from", &config.from),
            ("to_field", &config.to_field),
            ("subject_field", &config.subject_field),
            ("body_field", &config.body_field),
        ] {
            if v.trim().is_empty() {
                return Err(Diagnostic::error(format!("`{k}` must not be blank."))
                    .at_path(KeyPath::root().key(k)));
            }
        }
        Ok(Box::new(Runner { config }))
    }
}

/// Runnable `mail` pipeline node.
struct Runner {
    /// Validated config.
    config: MailNodeConfig,
}

impl Node for Runner {
    /// Sends one email per record via [`send_mail`] and forwards batches downstream.
    fn run(self: Box<Self>, mut io: NodeIo) -> NodeFuture {
        Box::pin(async move {
            while let Some(batch) = io.input.recv().await {
                if io.env.cancel.is_cancelled() {
                    break;
                }
                let schema = batch.schema();
                let to_i = schema.index_of(&self.config.to_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.to_field
                    ))
                })?;
                let subj_i = schema.index_of(&self.config.subject_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.subject_field
                    ))
                })?;
                let body_i = schema.index_of(&self.config.body_field).map_err(|_| {
                    Diagnostic::error(format!(
                        "Column \"{}\" not found in input.",
                        self.config.body_field
                    ))
                })?;

                for row in 0..batch.num_rows() {
                    if batch.column(to_i).is_null(row) {
                        continue;
                    }
                    let to = array_value_to_string(batch.column(to_i), row).unwrap_or_default();
                    let subject = if batch.column(subj_i).is_null(row) {
                        String::new()
                    } else {
                        array_value_to_string(batch.column(subj_i), row).unwrap_or_default()
                    };
                    let body = if batch.column(body_i).is_null(row) {
                        String::new()
                    } else {
                        array_value_to_string(batch.column(body_i), row).unwrap_or_default()
                    };
                    let mail_cfg = MailConfig {
                        server: SmtpServer {
                            host: self.config.server.host.clone(),
                            port: self.config.server.port,
                            security: self.config.server.security,
                            user: self.config.server.user.clone(),
                            password: self.config.server.password.clone(),
                            timeout: self.config.server.timeout,
                        },
                        from: self.config.from.clone(),
                        to: vec![to],
                        cc: Vec::new(),
                        bcc: Vec::new(),
                        reply_to: None,
                        subject,
                        body,
                        html: self.config.html,
                        attachments: Vec::new(),
                        attach_previous_files: false,
                    };
                    send_mail(&mail_cfg).await?;
                }
                if !io.output.send(batch).await {
                    break;
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::nodes::testing::config;

    #[test]
    fn validates_mail_node_config() {
        let bad: MailNodeConfig = config(json!({
            "server": { "host": "" },
            "from": "a@b.com",
            "to_field": "to",
            "subject_field": "s",
            "body_field": "b"
        }));
        assert!(MailNode::build(bad).is_err());
    }
}
