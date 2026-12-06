//! Shared Kafka client configuration and connection helper for
//! `kafka_consumer` and `kafka_producer`, backed by pure-Rust `rskafka`.

use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use schemars::JsonSchema;
use serde::Deserialize;
use smeltd_core::{Diagnostic, KeyPath};

/// SASL authentication mechanism for Kafka brokers.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SaslMechanism {
    /// SASL/PLAIN.
    #[default]
    Plain,
    /// SASL/SCRAM-SHA-256.
    ScramSha256,
    /// SASL/SCRAM-SHA-512.
    ScramSha512,
}

/// SASL authentication credentials for Kafka brokers.
#[derive(Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaSasl {
    /// SASL mechanism (`plain`, `scram_sha256`, `scram_sha512`).
    #[serde(default)]
    pub mechanism: SaslMechanism,
    /// Username.
    pub username: String,
    /// Password (use `${secret:NAME}`).
    pub password: String,
}

impl std::fmt::Debug for KafkaSasl {
    /// Hides the password in debug output.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSasl")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"***")
            .finish()
    }
}

/// Validates `brokers`, `topic`, and optional `sasl` credentials.
///
/// # Errors
/// Empty/blank brokers, blank topic, or blank SASL username.
pub(crate) fn check_common(
    brokers: &[String],
    topic: &str,
    sasl: Option<&KafkaSasl>,
) -> Result<(), Diagnostic> {
    if brokers.is_empty() {
        return Err(Diagnostic::error(
            "\"brokers\" needs at least one broker address (host:port).",
        )
        .at_path(KeyPath::root().key("brokers")));
    }
    for (i, b) in brokers.iter().enumerate() {
        if b.trim().is_empty() {
            return Err(Diagnostic::error("Broker address can't be empty.")
                .at_path(KeyPath::root().key("brokers").index(i)));
        }
    }
    if topic.trim().is_empty() {
        return Err(
            Diagnostic::error("\"topic\" can't be empty.").at_path(KeyPath::root().key("topic"))
        );
    }
    if let Some(s) = sasl
        && s.username.trim().is_empty()
    {
        return Err(Diagnostic::error("SASL \"username\" can't be empty.")
            .at_path(KeyPath::root().key("sasl").key("username")));
    }
    Ok(())
}

/// Connects to the Kafka cluster described by `brokers` and optional `sasl`.
///
/// # Errors
/// Broker connection or metadata refresh failure.
pub(crate) async fn connect(
    brokers: &[String],
    sasl: Option<&KafkaSasl>,
) -> Result<Client, Diagnostic> {
    let mut builder = ClientBuilder::new(brokers.to_vec()).client_id("smeltd");
    if let Some(s) = sasl {
        let creds = Credentials::new(s.username.clone(), s.password.clone());
        let cfg = match s.mechanism {
            SaslMechanism::Plain => SaslConfig::Plain(creds),
            SaslMechanism::ScramSha256 => SaslConfig::ScramSha256(creds),
            SaslMechanism::ScramSha512 => SaslConfig::ScramSha512(creds),
        };
        builder = builder.sasl_config(cfg);
    }
    builder.build().await.map_err(|e| {
        Diagnostic::error(format!(
            "Could not connect to Kafka brokers ({}).",
            brokers.join(", ")
        ))
        .with_detail(e.to_string())
    })
}
