// src/error.rs
use crate::application::conversion_svc::ErrorConversionSvc;
use crate::config::ConfigError;
use crate::domain::kardex_engine::ErrorDominioKardex;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Error)]
pub enum AppError {
    #[error("Error de configuración: {0}")]
    Config(#[from] ConfigError),
    #[error("Error de base de datos: {0}")]
    Database(#[from] sqlx::Error),
    #[error("Error de dominio en Kardex: {0}")]
    Domain(#[from] ErrorDominioKardex),
    #[error("{0}")]
    Conversion(#[from] ErrorConversionSvc),
    #[error("{0}")]
    BadRequest(String),
    #[error("Error interno del servidor")]
    Internal(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Conflict(String),
   }

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = match &self {
            AppError::Config(err) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "CONFIG_ERROR",
                err.to_string(),
            ),
            AppError::Database(err) => {
                tracing::error!(error = %err, "Error en capa de base de datos");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "DATABASE_ERROR",
                    "Error al consultar o persistir en PostgreSQL".to_string(),
                )
            }
            AppError::Domain(err) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "KARDEX_DOMAIN_ERROR",
                err.to_string(),
            ),
            AppError::Conversion(err) => match err {
                ErrorConversionSvc::MismoProducto => (
                    StatusCode::BAD_REQUEST,
                    "SAME_PRODUCT",
                    err.to_string(),
                ),
                ErrorConversionSvc::Dominio(dom_err) => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "KARDEX_DOMAIN_ERROR",
                    dom_err.to_string(),
                ),
                ErrorConversionSvc::Db(db_err) => {
                    tracing::error!(error = %db_err, "Error de BD durante conversión");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "DATABASE_ERROR",
                        "Error de base de datos al ejecutar la conversión".to_string(),
                    )
                }
                ErrorConversionSvc::Serializacion(ser_err) => {
                    tracing::error!(error = %ser_err, "Error serializando payload outbox");
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "SERIALIZATION_ERROR",
                        "Error interno al preparar evento outbox".to_string(),
                    )
                }
            },
            AppError::BadRequest(msg) => (StatusCode::BAD_REQUEST, "BAD_REQUEST", msg.clone()),
            AppError::Internal(msg) => {
                tracing::error!(detail = %msg, "Error interno no controlado");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_ERROR",
                    "Error interno del servidor".to_string(),
                )
            },
            AppError::NotFound(msg) => (StatusCode::NOT_FOUND, "NOT_FOUND", msg.clone()),
            AppError::Conflict(msg) => (StatusCode::CONFLICT, "CONFLICT" ,msg.clone()),
        };

        let body = Json(ErrorBody { code, message });
        (status, body).into_response()
    }
}
