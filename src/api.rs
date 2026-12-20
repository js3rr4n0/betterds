//! Small JSON endpoints (account + stats). The hot path is the binary gateway.

use crate::state::{AppError, State};
use axum::extract::State as Ax;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use serde::Deserialize;
use std::sync::{Arc, OnceLock};
use tokio::sync::Semaphore;

#[derive(Deserialize)]
pub struct Creds {
    name: String,
    password: String,
}

fn token_response(r: Result<Result<String, AppError>, tokio::task::JoinError>) -> Response {
    match r {
        Ok(Ok(token)) => Json(serde_json_token(token)).into_response(),
        Ok(Err(AppError(code, msg))) => (
            StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST),
            msg,
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[derive(serde::Serialize)]
struct TokenBody {
    token: String,
}
fn serde_json_token(token: String) -> TokenBody {
    TokenBody { token }
}

/// Argon2 is deliberately slow (~20 ms) and uses 19 MiB per hash. Run it on
/// the blocking pool, but never more at once than there are cores: otherwise a
/// burst of logins could spin up hundreds of threads x 19 MiB.
fn kdf_permits() -> &'static Semaphore {
    static S: OnceLock<Semaphore> = OnceLock::new();
    S.get_or_init(|| {
        Semaphore::new(
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4),
        )
    })
}

pub async fn register(Ax(state): Ax<Arc<State>>, Json(c): Json<Creds>) -> Response {
    let _permit = kdf_permits().acquire().await;
    token_response(tokio::task::spawn_blocking(move || state.register(&c.name, &c.password)).await)
}

pub async fn login(Ax(state): Ax<Arc<State>>, Json(c): Json<Creds>) -> Response {
    let _permit = kdf_permits().acquire().await;
    token_response(tokio::task::spawn_blocking(move || state.login(&c.name, &c.password)).await)
}

#[derive(serde::Serialize)]
pub struct StatsBody {
    #[serde(flatten)]
    state: crate::state::Stats,
    rss_bytes: u64,
}

pub async fn stats(Ax(state): Ax<Arc<State>>) -> Json<StatsBody> {
    Json(StatsBody {
        state: state.stats(),
        rss_bytes: rss_bytes(),
    })
}

pub fn rss_bytes() -> u64 {
    // Linux: second field of /proc/self/statm is resident pages.
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map(|pages| pages * 4096)
        .unwrap_or(0)
}
