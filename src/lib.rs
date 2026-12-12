use sqlx::postgres::PgPoolOptions;
use sqlx::types::chrono::{DateTime, Utc};
use sqlx::{PgExecutor, PgPool};

#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum Status {
    Pending,
    Process,
    Success,
    Fail,
}

#[derive(Debug, sqlx::FromRow)]
pub struct Job {
    pub id: i64,
    pub kind: String,
    pub payload: serde_json::Value,
    pub status: Status,
    pub priority: i32,
    pub attempt: i32,
    pub max_attempts: i32,
    pub errors: serde_json::Value,
    pub run_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

pub fn echo(s: &str) -> String {
    s.to_string()
}

pub async fn connect(database_url: &str) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(5)
        .connect(database_url)
        .await
}

pub async fn ping(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT 1").execute(pool).await?;
    Ok(())
}

pub async fn insert(
    db: impl PgExecutor<'_>,
    kind: &str,
    payload: serde_json::Value,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("INSERT INTO irori (kind, payload, status) VALUES ($1, $2, $3) RETURNING id")
        .bind(kind)
        .bind(payload)
        .bind(Status::Pending)
        .fetch_one(db)
        .await
}

pub async fn fetch(db: impl PgExecutor<'_>, kind: &str) -> Result<Vec<Job>, sqlx::Error> {
    sqlx::query_as::<_, Job>(
        "SELECT id, kind, payload, status, priority, attempt, max_attempts, errors,
                run_at, created_at, completed_at
         FROM irori
         WHERE kind = $1 AND status = $2 AND run_at <= NOW()
         ORDER BY priority, run_at, id",
    )
    .bind(kind)
    .bind(Status::Pending)
    .fetch_all(db)
    .await
}
