mod api;
mod db;
mod gateway;
mod media;
mod state;
mod web;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use std::path::PathBuf;
use std::sync::Arc;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let data_dir = PathBuf::from(std::env::var("DATA_DIR").unwrap_or_else(|_| "data".into()));
    let bind = std::env::var("BIND").unwrap_or_else(|_| "0.0.0.0:8080".into());
    std::fs::create_dir_all(&data_dir)?;

    let (db, loaded) = db::Db::open(&data_dir.join("betterds.redb"))?;
    let state = Arc::new(state::State::new(
        db.clone(),
        loaded,
        data_dir.join("media"),
    ));

    let app = Router::new()
        .route("/", get(web::index))
        .route("/app.js", get(web::js))
        .route("/style.css", get(web::css))
        .route("/gateway", get(gateway::upgrade))
        .route("/api/register", post(api::register))
        .route("/api/login", post(api::login))
        .route("/api/stats", get(api::stats))
        .route(
            "/api/upload",
            post(media::upload).layer(DefaultBodyLimit::max(media::MAX_UPLOAD)),
        )
        .route("/media/{hash}/{kind}", get(media::serve))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind).await?;
    tracing::info!("betterds listening on http://{bind}");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    // Make sure nothing still queued for the writer is lost on shutdown.
    tokio::task::spawn_blocking(move || db.flush()).await?;
    tracing::info!("shut down cleanly");
    Ok(())
}
