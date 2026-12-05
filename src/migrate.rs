//! The crate's embedded SQL migrations.

/// The crate's migrations, recorded in `_sqlx_migrations_job` (see `sqlx.toml`).
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();
