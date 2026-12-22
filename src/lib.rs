//! A durable job queue over HTTP, backed by PostgreSQL.
//! Delivery is at-least-once: workers must make their side effects idempotent.
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    BadRequest(&'static str),
    #[error("job not found")]
    NotFound,
    #[error("lease is not held (expired, superseded or finished)")]
    LeaseLost,
    #[error("internal error")]
    Db(#[from] sqlx::Error),
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match &self {
            Error::BadRequest(_) => StatusCode::BAD_REQUEST,
            Error::NotFound => StatusCode::NOT_FOUND,
            Error::LeaseLost => StatusCode::CONFLICT,
            Error::Db(e) => {
                tracing::error!(error = %e, "database error");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        (status, Json(json!({ "error": self.to_string() }))).into_response()
    }
}

#[derive(Serialize, sqlx::FromRow)]
pub struct Job {
    id: Uuid,
    queue: String,
    payload: Value,
    status: String,
    attempts: i32,
    max_attempts: i32,
    run_at: DateTime<Utc>,
    lease_token: Option<Uuid>,
    last_error: Option<String>,
}

const COLS: &str =
    "id, queue, payload, status, attempts, max_attempts, run_at, lease_token, last_error";

#[derive(Deserialize)]
struct Enqueue {
    queue: String,
    payload: Value,
    max_attempts: Option<i32>,
    idempotency_key: Option<String>,
}

async fn enqueue(
    State(db): State<PgPool>,
    Json(req): Json<Enqueue>,
) -> Result<(StatusCode, Json<Value>), Error> {
    let max = req.max_attempts.unwrap_or(5);
    if req.queue.is_empty() || !(1..=100).contains(&max) {
        return Err(Error::BadRequest(
            "queue required; max_attempts must be 1-100",
        ));
    }
    let inserted: Option<Uuid> = sqlx::query_scalar(
        "INSERT INTO jobs (id, queue, payload, max_attempts, idempotency_key)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (queue, idempotency_key) DO NOTHING RETURNING id",
    )
    .bind(Uuid::new_v4())
    .bind(&req.queue)
    .bind(&req.payload)
    .bind(max)
    .bind(&req.idempotency_key)
    .fetch_optional(&db)
    .await?;
    if let Some(id) = inserted {
        return Ok((StatusCode::CREATED, Json(json!({ "id": id }))));
    }
    let id: Uuid =
        sqlx::query_scalar("SELECT id FROM jobs WHERE queue = $1 AND idempotency_key = $2")
            .bind(&req.queue)
            .bind(&req.idempotency_key)
            .fetch_one(&db)
            .await?;
    Ok((StatusCode::OK, Json(json!({ "id": id }))))
}

#[derive(Deserialize)]
struct Claim {
    queue: String,
    limit: Option<i64>,
    lease_secs: Option<i32>,
}

async fn claim(State(db): State<PgPool>, Json(req): Json<Claim>) -> Result<Json<Vec<Job>>, Error> {
    let limit = req.limit.unwrap_or(1);
    let lease = req.lease_secs.unwrap_or(30);
    if !(1..=100).contains(&limit) || !(1..=3600).contains(&lease) {
        return Err(Error::BadRequest("limit must be 1-100; lease_secs 1-3600"));
    }
    // A worker that died on the final attempt leaves the job to be buried here.
    sqlx::query(
        "UPDATE jobs SET status = 'dead', lease_token = NULL,
                last_error = 'lease expired on final attempt'
         WHERE queue = $1 AND status = 'running' AND lease_expires <= now()
           AND attempts >= max_attempts",
    )
    .bind(&req.queue)
    .execute(&db)
    .await?;
    // SKIP LOCKED lets concurrent claimers take different rows without waiting.
    let sql = format!(
        "WITH picked AS (
             SELECT id AS pid FROM jobs
             WHERE queue = $1 AND attempts < max_attempts AND (
                   (status = 'ready' AND run_at <= now())
                OR (status = 'running' AND lease_expires <= now()))
             ORDER BY run_at
             FOR UPDATE SKIP LOCKED
             LIMIT $2)
         UPDATE jobs SET status = 'running', attempts = attempts + 1,
                lease_token = gen_random_uuid(),
                lease_expires = now() + make_interval(secs => $3)
         FROM picked WHERE jobs.id = picked.pid
         RETURNING {COLS}"
    );
    let jobs = sqlx::query_as::<_, Job>(&sql)
        .bind(&req.queue)
        .bind(limit)
        .bind(f64::from(lease))
        .fetch_all(&db)
        .await?;
    Ok(Json(jobs))
}

#[derive(Deserialize)]
struct Lease {
    lease_token: Uuid,
    error: Option<String>,
    extend_secs: Option<i32>,
}

/// Every worker update is guarded by this, so a stale worker changes nothing.
const HELD: &str = "id = $1 AND lease_token = $2 AND status = 'running' AND lease_expires > now()";

fn held(rows: u64) -> Result<StatusCode, Error> {
    match rows {
        1 => Ok(StatusCode::NO_CONTENT),
        _ => Err(Error::LeaseLost),
    }
}

async fn complete(
    State(db): State<PgPool>,
    Path(id): Path<Uuid>,
    Json(req): Json<Lease>,
) -> Result<StatusCode, Error> {
    let sql = format!("UPDATE jobs SET status = 'done', lease_token = NULL WHERE {HELD}");
    let done = sqlx::query(&sql)
        .bind(id)
        .bind(req.lease_token)
        .execute(&db)
        .await?;
    held(done.rows_affected())
}

async fn fail(
    State(db): State<PgPool>,
    Path(id): Path<Uuid>,
    Json(req): Json<Lease>,
) -> Result<StatusCode, Error> {
    // Exponential backoff: 2, 4, 8 ... seconds, capped at one hour.
    let sql = format!(
        "UPDATE jobs SET
            status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'ready' END,
            run_at = now() + make_interval(secs => LEAST(power(2, attempts), 3600)),
            last_error = $3, lease_token = NULL
         WHERE {HELD}"
    );
    let done = sqlx::query(&sql)
        .bind(id)
        .bind(req.lease_token)
        .bind(req.error)
        .execute(&db)
        .await?;
    held(done.rows_affected())
}

async fn heartbeat(
    State(db): State<PgPool>,
    Path(id): Path<Uuid>,
    Json(req): Json<Lease>,
) -> Result<StatusCode, Error> {
    let secs = req.extend_secs.unwrap_or(30);
    if !(1..=3600).contains(&secs) {
        return Err(Error::BadRequest("extend_secs must be 1-3600"));
    }
    let sql =
        format!("UPDATE jobs SET lease_expires = now() + make_interval(secs => $3) WHERE {HELD}");
    let done = sqlx::query(&sql)
        .bind(id)
        .bind(req.lease_token)
        .bind(f64::from(secs))
        .execute(&db)
        .await?;
    held(done.rows_affected())
}

async fn show(State(db): State<PgPool>, Path(id): Path<Uuid>) -> Result<Json<Job>, Error> {
    let sql = format!("SELECT {COLS} FROM jobs WHERE id = $1");
    let mut job = sqlx::query_as::<_, Job>(&sql)
        .bind(id)
        .fetch_optional(&db)
        .await?
        .ok_or(Error::NotFound)?;
    job.lease_token = None; // only the claimer may see the token
    Ok(Json(job))
}

async fn requeue(State(db): State<PgPool>, Path(id): Path<Uuid>) -> Result<StatusCode, Error> {
    let done = sqlx::query(
        "UPDATE jobs SET status = 'ready', attempts = 0, run_at = now()
         WHERE id = $1 AND status = 'dead'",
    )
    .bind(id)
    .execute(&db)
    .await?;
    match done.rows_affected() {
        1 => Ok(StatusCode::NO_CONTENT),
        _ => Err(Error::NotFound),
    }
}

async fn stats(State(db): State<PgPool>) -> Result<Json<Value>, Error> {
    let rows: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT queue, status, count(*) FROM jobs GROUP BY 1, 2 ORDER BY 1, 2")
            .fetch_all(&db)
            .await?;
    Ok(Json(
        rows.into_iter()
            .map(|(queue, status, count)| json!({"queue": queue, "status": status, "count": count}))
            .collect(),
    ))
}

pub fn app(db: PgPool) -> Router {
    Router::new()
        .route("/jobs", post(enqueue))
        .route("/jobs/claim", post(claim))
        .route("/jobs/{id}", get(show))
        .route("/jobs/{id}/complete", post(complete))
        .route("/jobs/{id}/fail", post(fail))
        .route("/jobs/{id}/heartbeat", post(heartbeat))
        .route("/jobs/{id}/requeue", post(requeue))
        .route("/stats", get(stats))
        .with_state(db)
}
