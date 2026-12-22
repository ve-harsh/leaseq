use axum::{body::Body, http::Request, Router};
use serde_json::{json, Value};
use sqlx::PgPool;
use tower::ServiceExt;

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    key: Option<&str>,
    body: Value,
) -> (u16, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(k) = key {
        req = req.header("idempotency-key", k);
    }
    let res = app
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = res.status().as_u16();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn enqueue(app: &Router, body: Value) -> (u16, Value) {
    call(app, "POST", "/jobs", None, body).await
}

async fn claim(app: &Router, limit: i64) -> Vec<Value> {
    let (s, v) = call(
        app,
        "POST",
        "/jobs/claim",
        None,
        json!({"queue": "q", "limit": limit}),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    v.as_array().unwrap().clone()
}

async fn act(app: &Router, job: &Value, action: &str) -> u16 {
    let uri = format!("/jobs/{}/{action}", job["id"].as_str().unwrap());
    let body = json!({"lease_token": job["lease_token"], "error": "boom"});
    call(app, "POST", &uri, None, body).await.0
}

#[sqlx::test]
async fn concurrent_workers_never_share_a_job(db: PgPool) {
    let app = leaseq::app(db);
    for i in 0..500 {
        enqueue(&app, json!({"queue": "q", "payload": i})).await;
    }
    let mut workers = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let app = app.clone();
        workers.spawn(async move {
            let mut ids = Vec::new();
            loop {
                let jobs = claim(&app, 7).await;
                if jobs.is_empty() {
                    break ids;
                }
                for j in jobs {
                    assert_eq!(act(&app, &j, "complete").await, 204);
                    ids.push(j["id"].as_str().unwrap().to_owned());
                }
            }
        });
    }
    let all: Vec<String> = workers.join_all().await.into_iter().flatten().collect();
    let unique: std::collections::HashSet<_> = all.iter().collect();
    assert_eq!((all.len(), unique.len()), (500, 500));
}

#[sqlx::test]
async fn idempotency_key_deduplicates(db: PgPool) {
    let app = leaseq::app(db);
    let body = json!({"queue": "q", "payload": 1, "idempotency_key": "k"});
    let (a, first) = enqueue(&app, body.clone()).await;
    let (b, second) = enqueue(&app, body).await;
    assert_eq!((a, b), (201, 200));
    assert_eq!(first["id"], second["id"]);
}

#[sqlx::test]
async fn failures_back_off_then_dead_letter(db: PgPool) {
    let app = leaseq::app(db.clone());
    enqueue(&app, json!({"queue": "q", "payload": 1, "max_attempts": 2})).await;
    let job = claim(&app, 1).await.remove(0);
    assert_eq!(act(&app, &job, "fail").await, 204);
    assert!(
        claim(&app, 1).await.is_empty(),
        "backoff must delay the retry"
    );
    sqlx::query("UPDATE jobs SET run_at = now()")
        .execute(&db)
        .await
        .unwrap();
    let job = claim(&app, 1).await.remove(0);
    assert_eq!(act(&app, &job, "fail").await, 204);
    let uri = format!("/jobs/{}", job["id"].as_str().unwrap());
    assert_eq!(
        call(&app, "GET", &uri, None, Value::Null).await.1["status"],
        "dead"
    );
}

#[sqlx::test]
async fn expired_lease_is_reclaimed_and_old_worker_is_fenced(db: PgPool) {
    let app = leaseq::app(db.clone());
    enqueue(&app, json!({"queue": "q", "payload": 1})).await;
    let stale = claim(&app, 1).await.remove(0);
    sqlx::query("UPDATE jobs SET lease_expires = now()")
        .execute(&db)
        .await
        .unwrap();
    let fresh = claim(&app, 1).await.remove(0);
    assert_eq!(act(&app, &stale, "complete").await, 409);
    assert_eq!(act(&app, &fresh, "heartbeat").await, 204);
    assert_eq!(act(&app, &fresh, "complete").await, 204);
}
