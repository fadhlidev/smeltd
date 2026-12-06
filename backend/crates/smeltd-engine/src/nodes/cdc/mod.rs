//! Change Data Capture (CDC) source nodes (`postgres_cdc`, `mysql_cdc`)
//! emitting Debezium-compatible JSON/Arrow change envelopes with durable
//! checkpoint resume.

pub mod envelope;
pub mod mysql;
pub mod postgres;
#[cfg(test)]
mod tests;

pub use mysql::MysqlCdc;
pub use postgres::PostgresCdc;
