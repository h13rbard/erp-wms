// src/api/v1/conversiones.rs
use crate::application::conversion_svc::{
    ejecutar_conversion, ComandoConversion, RespuestaConversion,
};
use crate::error::AppError;
use crate::AppState;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use rust_decimal::Decimal;

pub async fn crear_conversion(
    State(state): State<AppState>,
    Json(cmd): Json<ComandoConversion>,
) -> Result<impl IntoResponse, AppError> {
    if cmd.referencia_documento.trim().is_empty() {
        return Err(AppError::BadRequest(
            "referencia_documento no puede estar vacía".to_string(),
        ));
    }
    if cmd.cantidad_a_convertir <= Decimal::ZERO {
        return Err(AppError::BadRequest(
            "cantidad_a_convertir debe ser mayor que cero".to_string(),
        ));
    }
    if cmd.factor1 <= Decimal::ZERO || cmd.factor2 <= Decimal::ZERO {
        return Err(AppError::BadRequest(
            "factor1 y factor2 deben ser mayores que cero".to_string(),
        ));
    }

    let respuesta: RespuestaConversion = ejecutar_conversion(&state.pool, cmd).await?;
    Ok((StatusCode::CREATED, Json(respuesta)))
}
