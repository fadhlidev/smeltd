//! The keys of a storage file (`storages/<name>.yaml`), as a file node's
//! config receives them under `storage`.

use std::borrow::Cow;
use std::fmt;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

/// A value kept out of `Debug` output: keys, passwords, tokens.
#[derive(Clone, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(transparent)]
pub struct Hidden(pub String);

impl fmt::Debug for Hidden {
    /// Always `***`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// Amazon S3, or an S3-compatible store reached through `endpoint`.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3Storage {
    /// Name of the storage (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// Region of the bucket, e.g. `eu-west-1`. Left out, `AWS_REGION` is used.
    #[serde(default)]
    pub region: Option<String>,
    /// Address of an S3-compatible server, e.g. `http://127.0.0.1:9000`.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Access key id. Left out, the usual AWS environment, profile or
    /// instance login is used.
    #[serde(default)]
    pub access_key_id: Option<String>,
    /// Secret of `access_key_id`. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub secret_access_key: Option<Hidden>,
    /// Session token of a temporary login. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub session_token: Option<Hidden>,
    /// Role to take on before reaching the bucket.
    #[serde(default)]
    pub role_arn: Option<String>,
    /// Read public buckets without logging in.
    #[serde(default)]
    pub anonymous: bool,
    /// Address buckets as `bucket.host` rather than `host/bucket`.
    #[serde(default)]
    pub virtual_host_style: bool,
}

/// Google Cloud Storage.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GcsStorage {
    /// Name of the storage (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// Service account key, the JSON file's content in base64. Give it as
    /// `${secret:NAME}`. Left out, the usual Google login is used.
    #[serde(default)]
    pub credential: Option<Hidden>,
    /// Service account key file on the machine running the pipeline.
    #[serde(default)]
    pub credential_path: Option<String>,
    /// OAuth access token. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub token: Option<Hidden>,
    /// Address of a GCS-compatible server.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Read public buckets without logging in.
    #[serde(default)]
    pub anonymous: bool,
}

/// Azure Blob Storage.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AzblobStorage {
    /// Name of the storage (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// Storage account name.
    pub account_name: String,
    /// Account key. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub account_key: Option<Hidden>,
    /// Shared access signature, instead of the account key. Give it as
    /// `${secret:NAME}`.
    #[serde(default)]
    pub sas_token: Option<Hidden>,
    /// Address of the blob service; `https://<account_name>.blob.core.windows.net`
    /// when left out.
    #[serde(default)]
    pub endpoint: Option<String>,
}

/// An FTP or FTPS server; the server itself comes from the file name.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FtpStorage {
    /// Name of the storage (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// User to log in as; anonymous when left out.
    #[serde(default)]
    pub user: Option<String>,
    /// Password of `user`. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub password: Option<Hidden>,
}

/// An SFTP (SSH) server; the server itself comes from the file name.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SftpStorage {
    /// Name of the storage (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// User to log in as.
    pub user: String,
    /// Password of `user`. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub password: Option<Hidden>,
    /// Private key (OpenSSH or PEM text), tried before the password. Give
    /// it as `${secret:NAME}`.
    #[serde(default)]
    pub private_key: Option<Hidden>,
    /// Private key file on the machine running the pipeline, instead of
    /// `private_key`.
    #[serde(default)]
    pub private_key_path: Option<String>,
    /// Passphrase of an encrypted private key. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub passphrase: Option<Hidden>,
    /// The server's key (`ssh-ed25519 AAAA...`) or its fingerprint
    /// (`SHA256:...`). Left out, the server must be listed in `known_hosts`.
    #[serde(default)]
    pub host_key: Option<String>,
    /// `known_hosts` file listing trusted servers; `~/.ssh/known_hosts`
    /// when left out.
    #[serde(default)]
    pub known_hosts: Option<String>,
}

/// A web server files are read from (never written); the server comes
/// from the file name.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpStorage {
    /// Name of the storage (its file name); set by the run.
    #[serde(default)]
    pub name: Option<String>,
    /// User for basic login.
    #[serde(default)]
    pub user: Option<String>,
    /// Password of `user`. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub password: Option<Hidden>,
    /// Bearer token, instead of a user. Give it as `${secret:NAME}`.
    #[serde(default)]
    pub token: Option<Hidden>,
}

/// A storage file, after the run filled in its references. Its `Debug`
/// hides keys, passwords and tokens.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Storage {
    /// Amazon S3 or S3-compatible (`s3://` names).
    S3(S3Storage),
    /// Google Cloud Storage (`gs://` names).
    Gcs(GcsStorage),
    /// Azure Blob Storage (`azblob://` names).
    Azblob(AzblobStorage),
    /// FTP or FTPS (`ftp://`, `ftps://` names).
    Ftp(FtpStorage),
    /// SFTP (`sftp://` names).
    Sftp(SftpStorage),
    /// HTTP or HTTPS (`http://`, `https://` names), read only.
    Http(HttpStorage),
}

impl Storage {
    /// The `type` as written in files.
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::S3(_) => "s3",
            Self::Gcs(_) => "gcs",
            Self::Azblob(_) => "azblob",
            Self::Ftp(_) => "ftp",
            Self::Sftp(_) => "sftp",
            Self::Http(_) => "http",
        }
    }

    /// The file name, when the run read it from a file.
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::S3(s) => s.name.as_deref(),
            Self::Gcs(s) => s.name.as_deref(),
            Self::Azblob(s) => s.name.as_deref(),
            Self::Ftp(s) => s.name.as_deref(),
            Self::Sftp(s) => s.name.as_deref(),
            Self::Http(s) => s.name.as_deref(),
        }
    }

    /// How messages name it: `storage "lake"`, or `the s3 storage`.
    pub fn label(&self) -> String {
        match self.name() {
            Some(n) => format!("storage \"{n}\""),
            None => format!("the {} storage", self.type_name()),
        }
    }
}

/// A step's `storage` key: a name before the run reads the file, the
/// whole storage after.
#[derive(Debug, Clone)]
pub enum StorageRef {
    /// Only the name: the definition is being checked outside a run.
    Named(String),
    /// The storage file, read and filled in by the run.
    Resolved(Box<Storage>),
}

impl<'de> Deserialize<'de> for StorageRef {
    /// A string is a name; a mapping is a whole storage.
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        /// Visitor telling names from mappings.
        struct RefVisitor;
        impl<'de> Visitor<'de> for RefVisitor {
            type Value = StorageRef;

            /// What the key must hold.
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the name of a storage")
            }

            /// A borrowed name.
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StorageRef::Named(v.to_owned()))
            }

            /// An owned name.
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(StorageRef::Named(v))
            }

            /// A whole storage.
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                Storage::deserialize(de::value::MapAccessDeserializer::new(map))
                    .map(|s| StorageRef::Resolved(Box::new(s)))
            }
        }
        d.deserialize_any(RefVisitor)
    }
}

impl JsonSchema for StorageRef {
    /// Schema name.
    fn schema_name() -> Cow<'static, str> {
        "StorageRef".into()
    }

    /// A storage name in files; the run puts the storage itself.
    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let whole = generator.subschema_for::<Storage>();
        json_schema!({
            "description": "Name of a storage file in the project's `storages/` folder: the login for remote files (`s3://`, `gs://`, `azblob://`, `ftp://`, `sftp://`, `http://`).",
            "x-smeltd-widget": "storage",
            "anyOf": [
                { "type": "string", "pattern": "^[A-Za-z0-9_][A-Za-z0-9_-]*$" },
                whole
            ]
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Names stay names; mappings become storages of their type.
    #[test]
    fn reads_refs() {
        let r: StorageRef = serde_json::from_value(json!("lake")).expect("name");
        assert!(matches!(r, StorageRef::Named(n) if n == "lake"));
        let r: StorageRef = serde_json::from_value(json!({
            "type": "s3", "name": "lake", "region": "eu", "secret_access_key": "k"
        }))
        .expect("s3");
        let StorageRef::Resolved(s) = r else {
            panic!("resolved")
        };
        assert_eq!((s.type_name(), s.name()), ("s3", Some("lake")));
        assert_eq!(s.label(), "storage \"lake\"");
        assert!(!format!("{s:?}").contains("\"k\""), "{s:?}");
        let types = [
            (json!({"type": "gcs"}), "gcs"),
            (json!({"type": "azblob", "account_name": "a"}), "azblob"),
            (json!({"type": "ftp", "user": "u"}), "ftp"),
            (json!({"type": "sftp", "user": "u"}), "sftp"),
            (json!({"type": "http", "token": "t"}), "http"),
        ];
        for (v, t) in types {
            let s: Storage = serde_json::from_value(v).expect(t);
            assert_eq!(s.type_name(), t);
            assert_eq!(s.name(), None);
            assert_eq!(s.label(), format!("the {t} storage"));
        }
        assert!(serde_json::from_value::<StorageRef>(json!(3)).is_err());
    }

    /// Unknown keys and types are refused.
    #[test]
    fn refuses_unknown_keys() {
        assert!(serde_json::from_value::<Storage>(json!({"type": "s3", "bukket": "x"})).is_err());
        assert!(serde_json::from_value::<Storage>(json!({"type": "smb"})).is_err());
        assert!(serde_json::from_value::<Storage>(json!({"type": "azblob"})).is_err());
        assert!(serde_json::from_value::<Storage>(json!({"type": "sftp"})).is_err());
    }

    /// The schema hints the storage picker.
    #[test]
    fn schema_has_widget() {
        let s = schemars::schema_for!(StorageRef);
        assert_eq!(s.as_value()["x-smeltd-widget"], "storage");
    }
}
