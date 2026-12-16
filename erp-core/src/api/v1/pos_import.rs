use crate::application::csv_import_svc::{
    importar_ventas_pos_desde_csv, ErrorCsvImportSvc, ImportarVentasPosCsvParams,
};
use crate::application::pos_import_svc::{
    importar_ventas_pos_diarias, ErrorPosImportSvc, ImportarVentasPosRequest,
    ImportarVentasPosResponse,
};
use crate::error::AppError;
use crate::AppState;
use axum::extract::{Query, State};
use axum::routing::post;
use axum::{Json, Router};
use chrono::NaiveDate;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct ImportarPosCsvQuery {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    #[serde(default = "default_sistema_pos")]
    pub sistema_pos: String,
    #[serde(default = "default_true_csv")]
    pub ignorar_tickets_duplicados: bool,
}

fn default_sistema_pos() -> String {
    "POS_CSV".to_string()
}

fn default_true_csv() -> bool {
    true
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/pos/importar-ventas", post(importar_ventas_pos_handler))
        .route("/pos/importar-csv", post(importar_ventas_pos_csv_handler))
}

async fn importar_ventas_pos_handler(
    State(state): State<AppState>,
    Json(payload): Json<ImportarVentasPosRequest>,
) -> Result<Json<ImportarVentasPosResponse>, AppError> {
    let resp = importar_ventas_pos_diarias(&state.pool, payload)
        .await
        .map_err(mapear_error_pos)?;
    Ok(Json(resp))
}

async fn importar_ventas_pos_csv_handler(
    State(state): State<AppState>,
    Query(query): Query<ImportarPosCsvQuery>,
    csv_body: String,
) -> Result<Json<ImportarVentasPosResponse>, AppError> {
    let resp = importar_ventas_pos_desde_csv(
        &state.pool,
        ImportarVentasPosCsvParams {
            sucursal_id: query.sucursal_id,
            fecha_corte: query.fecha_corte,
            usuario_id: query.usuario_id,
            sistema_pos: query.sistema_pos,
            ignorar_tickets_duplicados: query.ignorar_tickets_duplicados,
        },
        &csv_body,
    )
    .await
    .map_err(mapear_error_csv_pos)?;

    Ok(Json(resp))
}

fn mapear_error_csv_pos(err: ErrorCsvImportSvc) -> AppError {
    match err {
        ErrorCsvImportSvc::Pos(e) => mapear_error_pos(e),
        ErrorCsvImportSvc::CsvVacio
        | ErrorCsvImportSvc::ColumnaFaltante(_)
        | ErrorCsvImportSvc::FormatoFilaInvalido { .. } => AppError::BadRequest(err.to_string()),
        ErrorCsvImportSvc::Conciliacion(e) => AppError::BadRequest(e.to_string()),
    }
}

fn mapear_error_pos(err: ErrorPosImportSvc) -> AppError {
    match err {
        ErrorPosImportSvc::SucursalNoValida(_)
        | ErrorPosImportSvc::AlmacenNoEncontrado(_)
        | ErrorPosImportSvc::LoteVacio
        | ErrorPosImportSvc::TicketSinLineas(_)
        | ErrorPosImportSvc::CantidadInvalida { .. }
        | ErrorPosImportSvc::ProductoNoEncontrado { .. }
        | ErrorPosImportSvc::PackageUidInvalido(_)
        | ErrorPosImportSvc::PaqueteInsuficiente { .. }
        | ErrorPosImportSvc::StockInsuficiente { .. } => AppError::BadRequest(err.to_string()),
        ErrorPosImportSvc::Db(db_err) => AppError::Database(db_err),
    }
}
