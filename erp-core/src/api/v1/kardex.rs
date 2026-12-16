use crate::error::AppError;
use crate::AppState;
use axum::extract::rejection::QueryRejection;
use axum::extract::{FromRequestParts, Query, State};
use axum::http::request::Parts;
use axum::routing::get;
use axum::{Json, Router};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

pub struct JsonQuery<T>(pub T);

impl<T, S> FromRequestParts<S> for JsonQuery<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(JsonQuery(value)),
            Err(rejection) => Err(AppError::BadRequest(formatear_error_query(rejection))),
        }
    }
}

fn formatear_error_query(rejection: QueryRejection) -> String {
    match rejection {
        QueryRejection::FailedToDeserializeQueryString(err) => {
            format!("Parámetros de consulta inválidos: {err}")
        }
        other => other.to_string(),
    }
}

#[derive(Deserialize)]
pub struct ConsultaKardexQuery {
    pub almacen_id: Option<Uuid>,
    pub producto_id: Option<Uuid>,
    pub folio_operacion: Option<Uuid>,
    pub limite: Option<i64>,
}

#[derive(Serialize, FromRow)]
pub struct MovimientoKardexItem {
    pub id: i64,
    pub folio_operacion: Uuid,
    pub almacen_id: Uuid,
    pub producto_id: Uuid,
    pub usuario_id: Uuid,
    pub tipo: String,
    pub referencia_documento: String,
    pub cantidad: Decimal,
    pub saldo_anterior: Decimal,
    pub saldo_nuevo: Decimal,
    pub costo_unitario: Decimal,
    pub costo_promedio_resultante: Decimal,
    pub notas: Option<String>,
}

#[derive(Serialize)]
pub struct RespuestaKardex {
    pub almacen_id: Option<Uuid>,
    pub producto_id: Option<Uuid>,
    pub folio_operacion: Option<Uuid>,
    pub total_movimientos: usize,
    pub movimientos: Vec<MovimientoKardexItem>,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/inventario/kardex", get(listar_movimientos_kardex))
}

async fn listar_movimientos_kardex(
    State(state): State<AppState>,
    JsonQuery(params): JsonQuery<ConsultaKardexQuery>,
) -> Result<Json<RespuestaKardex>, AppError> {
    if params.folio_operacion.is_none()
        && params.almacen_id.is_none()
        && params.producto_id.is_none()
    {
        return Err(AppError::BadRequest(
            "Debes enviar al menos folio_operacion, almacen_id o producto_id".to_string(),
        ));
    }

    let limite = params.limite.unwrap_or(50).clamp(1, 500);

    let movimientos: Vec<MovimientoKardexItem> = sqlx::query_as::<_, MovimientoKardexItem>(
        r#"
        SELECT
            id,
            folio_operacion,
            almacen_id,
            producto_id,
            usuario_id,
            tipo::text AS tipo,
            referencia_documento,
            cantidad,
            saldo_anterior,
            saldo_nuevo,
            costo_unitario,
            costo_promedio_resultante,
            notas
        FROM kardex_movimientos
        WHERE ($1::uuid IS NULL OR almacen_id = $1)
          AND ($2::uuid IS NULL OR producto_id = $2)
          AND ($3::uuid IS NULL OR folio_operacion = $3)
        ORDER BY id ASC
        LIMIT $4
        "#,
    )
    .bind(params.almacen_id)
    .bind(params.producto_id)
    .bind(params.folio_operacion)
    .bind(limite)
    .fetch_all(&state.pool)
    .await?;

    let total_movimientos = movimientos.len();

    Ok(Json(RespuestaKardex {
        almacen_id: params.almacen_id,
        producto_id: params.producto_id,
        folio_operacion: params.folio_operacion,
        total_movimientos,
        movimientos,
    }))
}
