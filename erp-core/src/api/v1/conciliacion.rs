use crate::application::conciliacion_svc::{
    ejecutar_conciliacion_con_metrc, ejecutar_conciliacion_tres_vias,
    obtener_detalle_conciliacion, resolver_conciliacion_tres_vias,
    ConciliacionDetalleResponse, ConsultaConciliacionQuery, EjecutarConciliacionMetrcRequest,
    EjecutarConciliacionTresViasRequest, EjecutarConciliacionTresViasResponse,
    ErrorConciliacionSvc, ResolverConciliacionRequest, ResolverConciliacionResponse,
};
use crate::error::AppError;
use crate::AppState;
use axum::extract::{Path, Query, State};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use uuid::Uuid;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/conciliaciones/tres-vias", post(ejecutar_conciliacion))
        .route("/conciliaciones/metrc", post(ejecutar_conciliacion_metrc))
        .route("/conciliaciones/{id}", get(get_detalle_conciliacion))
        .route("/conciliaciones/{id}/resolver", patch(patch_resolver_conciliacion))
        .route("/conciliaciones/metrc-csv", post(ejecutar_conciliacion_metrc_csv))
}

pub async fn ejecutar_conciliacion(
    State(state): State<AppState>,
    Json(payload): Json<EjecutarConciliacionTresViasRequest>,
) -> Result<Json<EjecutarConciliacionTresViasResponse>, AppError> {
    let resp = ejecutar_conciliacion_tres_vias(&state.pool, payload)
        .await
        .map_err(mapear_error_conciliacion)?;

    Ok(Json(resp))
}

pub async fn ejecutar_conciliacion_metrc(
    State(state): State<AppState>,
    Json(payload): Json<EjecutarConciliacionMetrcRequest>,
) -> Result<Json<EjecutarConciliacionTresViasResponse>, AppError> {
    let resp = ejecutar_conciliacion_con_metrc(&state.pool, payload)
        .await
        .map_err(mapear_error_conciliacion)?;

    Ok(Json(resp))
}

pub async fn get_detalle_conciliacion(
    State(state): State<AppState>,
    Path(conciliacion_id): Path<Uuid>,
    Query(query): Query<ConsultaConciliacionQuery>,
) -> Result<Json<ConciliacionDetalleResponse>, AppError> {
    let resp = obtener_detalle_conciliacion(
        &state.pool,
        conciliacion_id,
        query.solo_discrepancias,
    )
    .await
    .map_err(mapear_error_conciliacion)?;

    Ok(Json(resp))
}

pub async fn patch_resolver_conciliacion(
    State(state): State<AppState>,
    Path(conciliacion_id): Path<Uuid>,
    Json(payload): Json<ResolverConciliacionRequest>,
) -> Result<Json<ResolverConciliacionResponse>, AppError> {
    let resp = resolver_conciliacion_tres_vias(&state.pool, conciliacion_id, payload)
        .await
        .map_err(mapear_error_conciliacion)?;

    Ok(Json(resp))
}

#[derive(Debug, serde::Deserialize)]
pub struct ConciliacionMetrcCsvQuery {
    pub sucursal_id: Uuid,
    pub fecha_corte: chrono::NaiveDate,
    pub usuario_id: Uuid,
    #[serde(default = "default_true_metrc_csv")]
    pub importar_conteo_rafaga_del_dia: bool,
}

fn default_true_metrc_csv() -> bool {
    true
}

pub async fn ejecutar_conciliacion_metrc_csv(
    State(state): State<AppState>,
    Query(query): Query<ConciliacionMetrcCsvQuery>,
    csv_body: String,
) -> Result<Json<EjecutarConciliacionTresViasResponse>, AppError> {
    let resp = crate::application::csv_import_svc::ejecutar_conciliacion_metrc_desde_csv(
        &state.pool,
        crate::application::csv_import_svc::ConciliacionMetrcCsvParams {
            sucursal_id: query.sucursal_id,
            fecha_corte: query.fecha_corte,
            usuario_id: query.usuario_id,
            importar_conteo_rafaga_del_dia: query.importar_conteo_rafaga_del_dia,
        },
        &csv_body,
    )
    .await
    .map_err(|err| match err {
        crate::application::csv_import_svc::ErrorCsvImportSvc::Conciliacion(e) => {
            mapear_error_conciliacion(e)
        }
        otro => AppError::BadRequest(otro.to_string()),
    })?;

    Ok(Json(resp))
}

fn mapear_error_conciliacion(err: ErrorConciliacionSvc) -> AppError {
    match err {
        ErrorConciliacionSvc::ConciliacionNoEncontrada(_) => {
            AppError::NotFound(err.to_string())
        }
        ErrorConciliacionSvc::ConciliacionYaCerrada(_)
        | ErrorConciliacionSvc::SinDiscrepanciasPendientes(_) => {
            AppError::Conflict(err.to_string())
        }
        ErrorConciliacionSvc::SucursalNoValida(_)
        | ErrorConciliacionSvc::AlmacenNoValido(_)
        | ErrorConciliacionSvc::PackageUidInvalido(_)
        | ErrorConciliacionSvc::ProductoMetrcNoMapeado { .. }
        | ErrorConciliacionSvc::ValidacionNegocio(_)
        | ErrorConciliacionSvc::CantidadNegativa { .. } => {
            AppError::BadRequest(err.to_string())
        }
        ErrorConciliacionSvc::Db(db_err) => AppError::Database(db_err),
        ErrorConciliacionSvc::Serializacion(ser_err) => AppError::Internal(ser_err.to_string()),
    }
}

