// src/main.rs
pub mod api;
pub mod application;
pub mod config;
pub mod domain;
pub mod error;
pub mod infrastructure;

use crate::config::AppConfig;
use crate::error::AppError;
use crate::infrastructure::db::init_pool;
use crate::infrastructure::outbox_worker::{spawn_outbox_worker, OutboxWorkerConfig};
use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use axum::http::{header, Method};
use tower_http::cors::{Any, CorsLayer};
use serde::Serialize;
use sqlx::PgPool;
use tokio::signal;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    database: &'static str,
}

async fn health_check(State(state): State<AppState>) -> Result<Json<HealthResponse>, AppError> {
    sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.pool)
        .await?;

    Ok(Json(HealthResponse {
        status: "ok",
        database: "connected",
    }))
}

async fn wait_for_shutdown_signal(token: CancellationToken) {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("No se pudo instalar el manejador de señal Ctrl+C");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("No se pudo instalar el manejador de señal SIGTERM")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }

    tracing::info!("Señal de apagado recibida; cancelando worker de outbox y cerrando API...");
    token.cancel();
}

#[tokio::main]
async fn main() -> Result<(), AppError> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn")),
        )
        .init();

    let cfg = AppConfig::from_env()?;
    let pool = init_pool(&cfg).await?;
    tracing::info!(addr = %cfg.bind_addr, "Conexión a PostgreSQL 18.6 verificada");

    let shutdown_token = CancellationToken::new();

    let mut worker_cfg = OutboxWorkerConfig::from_env();
    if std::env::var("N8N_OUTBOX_WEBHOOK_URL").is_err() && !cfg.n8n_webhook_url.trim().is_empty() {
        worker_cfg.default_webhook_url = cfg.n8n_webhook_url.clone();
    }

    let worker_handle = spawn_outbox_worker(
        pool.clone(),
        worker_cfg.clone(),
        shutdown_token.clone(),
    );

    let state = AppState { pool };

    let cors = CorsLayer::new()
    .allow_origin(Any) // En producción restringir al dominio del frontend (ej. "https://erp.tudominio.com".parse::<HeaderValue>().unwrap())
    .allow_methods([
        Method::GET,
        Method::POST,
        Method::PATCH,
        Method::DELETE,
        Method::OPTIONS,
    ])
    .allow_headers([
        header::CONTENT_TYPE,
        header::AUTHORIZATION,
        header::ACCEPT,
    ]);

    let app = Router::new()
        .route("/health", get(health_check))
        .nest("/api/v1", api::v1::router())
        .layer(cors)
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(cfg.bind_addr)
        .await
        .map_err(|e| AppError::Internal(format!("No se pudo enlazar a {}: {e}", cfg.bind_addr)))?;

    tracing::info!(
        addr = %cfg.bind_addr,
        n8n_webhook_url = %worker_cfg.default_webhook_url,
        "Servidor Axum y worker n8n_outbox activos"
    );

    let server_res = axum::serve(listener, app)
        .with_graceful_shutdown(wait_for_shutdown_signal(shutdown_token.clone()))
        .await;

    shutdown_token.cancel();

    if let Err(join_err) = worker_handle.await {
        tracing::error!(error = %join_err, "Error al esperar finalización del worker n8n_outbox");
    }

    server_res.map_err(|e| AppError::Internal(format!("Error ejecutando servidor Axum: {e}")))?;

    tracing::info!("Apagado limpio completado");
    Ok(())
}
