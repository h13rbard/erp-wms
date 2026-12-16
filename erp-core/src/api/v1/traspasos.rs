 use crate::application::traspasos_svc::{
    cancelar_traspaso_en_transito, crear_y_enviar_traspaso, listar_traspasos,
    obtener_detalle_traspaso, recibir_traspaso_en_rafaga, validar_rafaga_uids,
    CancelarTraspasoRequest, CancelarTraspasoResponse, CrearEnviarTraspasoRequest,
    CrearEnviarTraspasoResponse, ErrorTraspasosSvc, ListarTraspasosQuery,
    RecibirTraspasoRafagaRequest, RecibirTraspasoRafagaResponse, TraspasoDetalleResponse,
    TraspasoResumenDto, ValidarRafagaUidsRequest, ValidarRafagaUidsResponse,
};
use crate::error::AppError;
use crate::AppState;
use axum::extract::{Path, Query, State};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use uuid::Uuid;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/traspasos", get(listar_traspasos_handler).post(crear_enviar_traspaso_handler))
        .route("/traspasos/{traspaso_id}", get(detalle_traspaso_handler))
        .route(
            "/traspasos/{traspaso_id}/recepcion-rafaga",
            post(recibir_traspaso_rafaga_handler),
        )
        .route(
            "/traspasos/{traspaso_id}/cancelar",
            patch(cancelar_traspaso_handler),
        )
        .route("/traspasos/validar-rafaga", post(validar_rafaga_handler))
}

async fn listar_traspasos_handler(
    State(state): State<AppState>,
    Query(query): Query<ListarTraspasosQuery>,
) -> Result<Json<Vec<TraspasoResumenDto>>, AppError> {
    let resp = listar_traspasos(&state.pool, query)
        .await
        .map_err(mapear_error_traspasos)?;
    Ok(Json(resp))
}

async fn detalle_traspaso_handler(
    State(state): State<AppState>,
    Path(traspaso_id): Path<Uuid>,
) -> Result<Json<TraspasoDetalleResponse>, AppError> {
    let resp = obtener_detalle_traspaso(&state.pool, traspaso_id)
        .await
        .map_err(mapear_error_traspasos)?;
    Ok(Json(resp))
}

async fn crear_enviar_traspaso_handler(
    State(state): State<AppState>,
    Json(payload): Json<CrearEnviarTraspasoRequest>,
) -> Result<Json<CrearEnviarTraspasoResponse>, AppError> {
    let resp = crear_y_enviar_traspaso(&state.pool, payload)
        .await
        .map_err(mapear_error_traspasos)?;
    Ok(Json(resp))
}

async fn recibir_traspaso_rafaga_handler(
    State(state): State<AppState>,
    Path(traspaso_id): Path<Uuid>,
    Json(payload): Json<RecibirTraspasoRafagaRequest>,
) -> Result<Json<RecibirTraspasoRafagaResponse>, AppError> {
    let resp = recibir_traspaso_en_rafaga(&state.pool, traspaso_id, payload)
        .await
        .map_err(mapear_error_traspasos)?;
    Ok(Json(resp))
}

async fn cancelar_traspaso_handler(
    State(state): State<AppState>,
    Path(traspaso_id): Path<Uuid>,
    Json(payload): Json<CancelarTraspasoRequest>,
) -> Result<Json<CancelarTraspasoResponse>, AppError> {
    let resp = cancelar_traspaso_en_transito(&state.pool, traspaso_id, payload)
        .await
        .map_err(mapear_error_traspasos)?;
    Ok(Json(resp))
}

async fn validar_rafaga_handler(
    State(state): State<AppState>,
    Json(payload): Json<ValidarRafagaUidsRequest>,
) -> Result<Json<ValidarRafagaUidsResponse>, AppError> {
    let resp = validar_rafaga_uids(&state.pool, payload)
        .await
        .map_err(mapear_error_traspasos)?;
    Ok(Json(resp))
}

fn mapear_error_traspasos(err: ErrorTraspasosSvc) -> AppError {
    match err {
        ErrorTraspasosSvc::TraspasoNoEncontrado(_) => AppError::NotFound(err.to_string()),
        ErrorTraspasosSvc::EstadoTraspasoInvalido(..) => AppError::Conflict(err.to_string()),
        ErrorTraspasosSvc::SucursalesIguales
        | ErrorTraspasosSvc::SucursalNoValida(_)
        | ErrorTraspasosSvc::AlmacenNoEncontrado(_)
        | ErrorTraspasosSvc::SucursalDestinoIncorrecta(..)
        | ErrorTraspasosSvc::SinItemsTraspaso
        | ErrorTraspasosSvc::CantidadInvalida
        | ErrorTraspasosSvc::StockInsuficienteOrigen { .. }
        | ErrorTraspasosSvc::PackageUidInvalido(_)
        | ErrorTraspasosSvc::PaqueteNoDisponibleEnOrigen(_)
        | ErrorTraspasosSvc::PaqueteNoCorrespondeATraspaso(_) => {
            AppError::BadRequest(err.to_string())
        }
        ErrorTraspasosSvc::Db(db_err) => AppError::Database(db_err),
        ErrorTraspasosSvc::Serializacion(ser_err) => AppError::Internal(ser_err.to_string()),
    }
}
