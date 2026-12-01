//! Checks a connection's keys fit together, before anything connects.

use super::config::{Connection, Driver};

/// A problem with a connection: what's wrong, and the key it's about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    /// Key inside the connection, like `host` or `pool.max`.
    pub key: &'static str,
    /// What's wrong, as a sentence.
    pub message: String,
}

impl Connection {
    /// Every key that is missing or out of range for the connection's
    /// type: servers need `host` and `user`; every type needs a `database`;
    /// the pool must allow at least one connection, keep no more idle than
    /// it allows, and wait at least a second.
    pub fn problems(&self) -> Vec<Problem> {
        let mut out = Vec::new();
        let mut push = |key, message: String| out.push(Problem { key, message });
        let blank = |s: &Option<String>| s.as_deref().is_none_or(|s| s.trim().is_empty());
        let kind = self.driver.name();
        if self.driver != Driver::Sqlite {
            if blank(&self.host) && self.driver != Driver::Bigquery {
                push(
                    "host",
                    format!("A {kind} connection needs \"host\": the server to connect to."),
                );
            }
            // BigQuery signs in with a key or token and has one host.
            if blank(&self.user) && self.driver != Driver::Bigquery {
                push(
                    "user",
                    format!("A {kind} connection needs \"user\": who to log in as."),
                );
            }
            if self.port == Some(0) {
                push("port", "\"port\" can't be 0.".to_owned());
            }
        }
        if self.driver == Driver::Snowflake && blank(&self.password) {
            push(
                "password",
                "A snowflake connection needs \"password\": the user's private key (PEM) or \
                 an access token, given as ${secret:NAME}."
                    .to_owned(),
            );
        }
        if self.driver == Driver::Bigquery && blank(&self.password) {
            push(
                "password",
                "A bigquery connection needs \"password\": a service account key (JSON) or \
                 an access token, given as ${secret:NAME}."
                    .to_owned(),
            );
        }
        if self.driver == Driver::Bigquery
            && self
                .options
                .get("dataset")
                .is_none_or(|d| d.trim().is_empty())
        {
            push(
                "options.dataset",
                "A bigquery connection needs \"options.dataset\": the dataset tables are in."
                    .to_owned(),
            );
        }
        if self.database.trim().is_empty() {
            let what = if self.driver == Driver::Sqlite {
                "the database file"
            } else {
                "the database to use"
            };
            push(
                "database",
                format!("\"database\" can't be empty: give {what}."),
            );
        }
        let p = &self.pool;
        if p.max == 0 {
            push("pool.max", "\"pool.max\" must be at least 1.".to_owned());
        }
        if p.min > p.max {
            push(
                "pool.min",
                format!(
                    "\"pool.min\" ({}) can't be more than \"pool.max\" ({}).",
                    p.min, p.max
                ),
            );
        }
        if p.acquire_timeout == 0 {
            push(
                "pool.acquire_timeout",
                "\"pool.acquire_timeout\" must be at least 1 second.".to_owned(),
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::{ConnectionRef, PoolConfig, SslMode};
    use super::*;

    /// A connection from JSON.
    fn conn(v: serde_json::Value) -> Connection {
        serde_json::from_value(v).expect("connection")
    }

    /// Keys of the problems of `v`.
    fn keys(v: serde_json::Value) -> Vec<&'static str> {
        conn(v).problems().into_iter().map(|p| p.key).collect()
    }

    /// Defaults fill every optional key.
    #[test]
    fn fills_defaults() {
        let c = conn(json!({ "type": "mysql", "host": "h", "database": "d", "user": "u" }));
        assert_eq!(c.driver, Driver::Mysql);
        assert_eq!(c.sslmode, SslMode::Prefer);
        assert_eq!(c.pool, PoolConfig::default());
        assert_eq!(c.pool.max, 10);
        assert_eq!(c.address(), "h:3306");
        assert_eq!(c.label(), "the mysql database \"d\"");
        assert!(c.problems().is_empty());
        let c = conn(
            json!({ "type": "sqlite", "database": "/x.db", "name": "local",
            "sslmode": "verify-full", "pool": { "max": 2 } }),
        );
        assert_eq!(c.address(), "/x.db");
        assert_eq!(c.label(), "connection \"local\"");
        assert_eq!(c.sslmode, SslMode::VerifyFull);
        assert_eq!((c.pool.max, c.pool.idle_timeout), (2, 600));
        assert!(c.problems().is_empty());
    }

    /// Every type has its port, SQLite none.
    #[test]
    fn knows_ports() {
        let ports: Vec<_> = [
            Driver::Postgres,
            Driver::Mysql,
            Driver::Mariadb,
            Driver::Sqlite,
            Driver::Sqlserver,
            Driver::Clickhouse,
            Driver::Snowflake,
            Driver::Bigquery,
        ]
        .map(Driver::default_port)
        .into();
        assert_eq!(
            ports,
            [
                Some(5432),
                Some(3306),
                Some(3306),
                None,
                Some(1433),
                Some(8123),
                Some(443),
                Some(443)
            ]
        );
        assert_eq!(Driver::Snowflake.name(), "snowflake");
        assert_eq!(Driver::Bigquery.name(), "bigquery");
        let c = conn(
            json!({ "type": "sqlserver", "host": "h", "port": 14330, "database": "d", "user": "u" }),
        );
        assert_eq!(c.address(), "h:14330");
    }

    /// Unknown types and keys are refused.
    #[test]
    fn refuses_unknown() {
        let e = serde_json::from_value::<Connection>(json!({ "type": "oracle", "database": "d" }))
            .expect_err("type");
        assert!(e.to_string().contains("unknown variant `oracle`"), "{e}");
        let e = serde_json::from_value::<Connection>(
            json!({ "type": "sqlite", "database": "d", "hots": "x" }),
        )
        .expect_err("key");
        assert!(e.to_string().contains("unknown field `hots`"), "{e}");
        let e = serde_json::from_value::<Connection>(json!({ "type": "sqlite" })).expect_err("db");
        assert!(e.to_string().contains("missing field `database`"), "{e}");
    }

    /// Missing and out-of-range keys are named.
    #[test]
    fn finds_problems() {
        assert_eq!(
            keys(json!({ "type": "postgres", "database": " ", "port": 0, "host": "" })),
            ["host", "user", "port", "database"]
        );
        assert_eq!(
            keys(
                json!({ "type": "sqlite", "database": "", "pool": { "max": 0, "acquire_timeout": 0 } })
            ),
            ["database", "pool.max", "pool.acquire_timeout"]
        );
        let p = conn(json!({ "type": "sqlite", "database": "d", "pool": { "max": 1, "min": 3 } }))
            .problems();
        assert_eq!(
            p[0].message,
            "\"pool.min\" (3) can't be more than \"pool.max\" (1)."
        );
        assert_eq!(
            keys(json!({ "type": "snowflake", "host": "h", "database": "d", "user": "u" })),
            ["password"]
        );
        assert!(
            keys(
                json!({ "type": "snowflake", "host": "h", "database": "d", "user": "u",
                "password": "k" })
            )
            .is_empty()
        );
        let p = conn(json!({ "type": "bigquery", "host": "h", "database": "d" })).problems();
        assert_eq!(p.len(), 2);
        assert!(
            p[0].message.contains("service account key"),
            "{}",
            p[0].message
        );
        assert_eq!(p[1].key, "options.dataset");
        assert!(
            keys(
                json!({ "type": "bigquery", "host": "h", "database": "d", "password": "t",
                "options": { "dataset": "ds" } })
            )
            .is_empty()
        );
        let p = conn(json!({ "type": "sqlite", "database": "" })).problems();
        assert!(p[0].message.contains("the database file"));
    }

    /// The password never shows in `Debug`.
    #[test]
    fn hides_the_password() {
        let c = conn(
            json!({ "type": "postgres", "host": "h", "database": "d", "user": "u", "password": "pw-91" }),
        );
        let s = format!("{c:?}");
        assert!(!s.contains("pw-91") && s.contains("\"***\""), "{s}");
        let r = ConnectionRef::Resolved(Box::new(c));
        assert!(!format!("{r:?}").contains("pw-91"));
    }

    /// A name or a whole connection both deserialize; others don't.
    #[test]
    fn reads_refs() {
        let r: ConnectionRef = serde_json::from_value(json!("shop")).expect("name");
        assert!(matches!(r, ConnectionRef::Named(n) if n == "shop"));
        let r: ConnectionRef =
            serde_json::from_value(json!({ "type": "sqlite", "database": "d" })).expect("whole");
        assert!(matches!(r, ConnectionRef::Resolved(c) if c.database == "d"));
        let e = serde_json::from_value::<ConnectionRef>(json!(5)).expect_err("number");
        assert!(e.to_string().contains("the name of a connection"), "{e}");
        let e = serde_json::from_value::<ConnectionRef>(json!({ "type": "x" })).expect_err("bad");
        assert!(e.to_string().contains("unknown variant"), "{e}");
        let r: ConnectionRef = serde_json::from_str("\"shop\"").expect("borrowed name");
        assert!(matches!(r, ConnectionRef::Named(_)));
    }

    /// The schema allows a name.
    #[test]
    fn has_a_schema() {
        let s = serde_json::to_string(&schemars::schema_for!(ConnectionRef)).expect("json");
        assert!(
            s.contains("connections/") && s.contains("\"Connection\""),
            "{s}"
        );
    }
}
