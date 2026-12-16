use crate::application::movimientos_trazables_svc::{
    registrar_movimiento_trazable, registrar_recepcion_proveedor, ErrorMovimientoTrazableSvc,
    RecepcionProveedorRequest, RecepcionProveedorResponse, RegistrarMovimientoTrazableRequest,
    RegistrarMovimientoTrazableResponse, TipoMovimientoTrazable,
};
use crate::error::AppError;
use crate::AppState;
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/movimientos-trazables", post(crear_movimiento_trazable))
        .route("/recepciones/proveedor", post(crear_recepcion_proveedor))
        .route("/mermas", post(registrar_merma_directa))
}

pub async fn crear_movimiento_trazable(
    State(state): State<AppState>,
    Json(payload): Json<RegistrarMovimientoTrazableRequest>,
) -> Result<Json<RegistrarMovimientoTrazableResponse>, AppError> {
    let resp = registrar_movimiento_trazable(&state.pool, payload)
        .await
        .map_err(mapear_error_movimiento_trazable)?;
    Ok(Json(resp))
}

pub async fn crear_recepcion_proveedor(
    State(state): State<AppState>,
    Json(payload): Json<RecepcionProveedorRequest>,
) -> Result<Json<RecepcionProveedorResponse>, AppError> {
    let resp = registrar_recepcion_proveedor(&state.pool, payload)
        .await
        .map_err(mapear_error_movimiento_trazable)?;
    Ok(Json(resp))
}

pub async fn registrar_merma_directa(
    State(state): State<AppState>,
    Json(mut payload): Json<RegistrarMovimientoTrazableRequest>,
) -> Result<Json<RegistrarMovimientoTrazableResponse>, AppError> {
    payload.tipo = TipoMovimientoTrazable::Merma;
    let resp = registrar_movimiento_trazable(&state.pool, payload)
        .await
        .map_err(mapear_error_movimiento_trazable)?;
    Ok(Json(resp))
}

fn mapear_error_movimiento_trazable(err: ErrorMovimientoTrazableSvc) -> AppError {
    match err {
        ErrorMovimientoTrazableSvc::SucursalNoValida(_)
        | ErrorMovimientoTrazableSvc::AlmacenNoEncontrado(_)
        | ErrorMovimientoTrazableSvc::CantidadInvalida
        | ErrorMovimientoTrazableSvc::PackageUidInvalido(_)
        | ErrorMovimientoTrazableSvc::BatchNumberRequerido
        | ErrorMovimientoTrazableSvc::CostoEntradaRequerido
        | ErrorMovimientoTrazableSvc::ProductoRequiereTrazabilidad(_)
        | ErrorMovimientoTrazableSvc::MotivoMermaRequerido
        | ErrorMovimientoTrazableSvc::RecepcionVacia
        | ErrorMovimientoTrazableSvc::PackageUidDuplicado(_)
        | ErrorMovimientoTrazableSvc::PackageUidNoEncontrado(_)
        | ErrorMovimientoTrazableSvc::EstadoPaqueteInvalido(..)
        | ErrorMovimientoTrazableSvc::SucursalPaqueteIncorrecta(..)
        | ErrorMovimientoTrazableSvc::SaldoPaqueteInsuficiente(..)
        | ErrorMovimientoTrazableSvc::SaldoAlmacenInsuficiente { .. } => {
            AppError::BadRequest(err.to_string())
        }
        ErrorMovimientoTrazableSvc::Db(db_err) => AppError::Database(db_err),
        ErrorMovimientoTrazableSvc::Serializacion(ser_err) => AppError::Internal(ser_err.to_string()),
    }
}
