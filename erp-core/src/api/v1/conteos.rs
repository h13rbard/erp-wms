use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{patch, post},
    Json, Router,
};
use serde_json::json;
use uuid::Uuid;

use crate::{
    application::conteos_svc::{ConteoError, ConteoRafagaService},
    domain::conteos::{AprobarConteoRequest, ProcesarConteoRafagaRequest},
    AppState,
};

impl IntoResponse for ConteoError {
    fn into_response(self) -> Response {
        let (status, mensaje) = match &self {
            ConteoError::RafagaVacia
            | ConteoError::CantidadNegativa(_)
            | ConteoError::AprobadorRequerido
            | ConteoError::AlmacenInvalido(_)
            | ConteoError::PaqueteInvalido(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            ConteoError::ConteoNoEncontrado(_) => (StatusCode::NOT_FOUND, self.to_string()),
            ConteoError::ConteoYaConciliado(_) | ConteoError::SinLineasPendientes(_) => {
                (StatusCode::CONFLICT, self.to_string())
            }
            ConteoError::Database(err) => {
                tracing::error!(error = ?err, "Error SQL en conteo cíclico en ráfaga");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Error interno al procesar el conteo cíclico".to_string(),
                )
            }
        };

        (
            status,
            Json(json!({
                "ok": false,
                "error": mensaje
            })),
        )
            .into_response()
    }
}

pub async fn post_conteo_ciclico_rafaga(
    State(state): State<AppState>,
    Json(payload): Json<ProcesarConteoRafagaRequest>,
) -> Result<impl IntoResponse, ConteoError> {
    let resultado = ConteoRafagaService::procesar_rafaga(&state.pool, payload).await?;
    Ok((StatusCode::CREATED, Json(resultado)))
}

pub async fn patch_aprobar_conteo(
    State(state): State<AppState>,
    Path(conciliacion_id): Path<Uuid>,
    Json(payload): Json<AprobarConteoRequest>,
) -> Result<impl IntoResponse, ConteoError> {
    let resultado =
        ConteoRafagaService::aprobar_conteo(&state.pool, conciliacion_id, payload).await?;
    Ok((StatusCode::OK, Json(resultado)))
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/conteos/ciclico-rafaga", post(post_conteo_ciclico_rafaga))
        .route("/conteos/{id}/aprobar", patch(patch_aprobar_conteo))
}
