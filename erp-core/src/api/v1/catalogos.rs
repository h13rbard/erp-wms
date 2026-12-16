use crate::error::AppError;
use crate::AppState;
use axum::extract::{Query, State};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize)]
pub struct SucursalCatalogoDto {
    pub id: Uuid,
    pub codigo: String,
    pub nombre: String,
    pub activa: bool,
}

#[derive(Debug, Serialize)]
pub struct ProductoCatalogoDto {
    pub id: Uuid,
    pub sku: String,
    pub codigo_barras: Option<String>,
    pub nombre: String,
    pub unidad_medida: String,
    pub precio_venta: Decimal,
    pub minimo: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct KardexReporteQuery {
    pub sucursal_id: Option<Uuid>,
    pub fecha_inicio: Option<NaiveDate>,
    pub fecha_fin: Option<NaiveDate>,
}

#[derive(Debug, Serialize)]
pub struct KardexMovimientoReporteDto {
    pub id: i64,
    pub fecha: DateTime<Utc>,
    pub sucursal_codigo: String,
    pub sucursal_nombre: String,
    pub tipo: String,
    pub referencia_documento: String,
    pub sku: String,
    pub producto_nombre: String,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad: Decimal,
    pub saldo_anterior: Decimal,
    pub saldo_nuevo: Decimal,
    pub costo_unitario: Decimal,
    pub notas: Option<String>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/catalogos/sucursales", get(listar_sucursales))
        .route("/catalogos/productos", get(listar_productos))
        .route("/reportes/kardex", get(listar_kardex_reporte))
}

async fn listar_sucursales(
    State(state): State<AppState>,
) -> Result<Json<Vec<SucursalCatalogoDto>>, AppError> {
    let rows = sqlx::query_as!(
        SucursalCatalogoDto,
        r#"
        SELECT id, codigo, nombre, activa
        FROM public.sucursales
        WHERE activa = TRUE
        ORDER BY CASE WHEN codigo = 'ALM-GRAL' THEN 0 ELSE 1 END, codigo ASC
        "#
    )
    .fetch_all(&state.pool)
    .await
    .map_err(AppError::Database)?;

    Ok(Json(rows))
}

async fn listar_productos(
    State(state): State<AppState>,
) -> Result<Json<Vec<ProductoCatalogoDto>>, AppError> {
    let rows = sqlx::query_as!(
        ProductoCatalogoDto,
        r#"
        SELECT id, sku, codigo_barras, nombre, unidad_medida, precio_venta, minimo
        FROM public.productos
        WHERE activo = TRUE AND baja = FALSE AND es_inventariable = TRUE
        ORDER BY sku ASC, nombre ASC
        "#
    )
    .fetch_all(&state.pool)
    .await
    .map_err(AppError::Database)?;

    Ok(Json(rows))
}

async fn listar_kardex_reporte(
    State(state): State<AppState>,
    Query(q): Query<KardexReporteQuery>,
) -> Result<Json<Vec<KardexMovimientoReporteDto>>, AppError> {
    let hoy = Utc::now().date_naive();
    let fecha_fin = q.fecha_fin.unwrap_or(hoy);
    let fecha_inicio = q.fecha_inicio.unwrap_or_else(|| fecha_fin - chrono::Days::new(30));

    let rows = sqlx::query_as!(
        KardexMovimientoReporteDto,
        r#"
        SELECT
            km.id,
            km.creado_en AS fecha,
            COALESCE(s.codigo, a.codigo) AS "sucursal_codigo!",
            COALESCE(s.nombre, a.nombre) AS "sucursal_nombre!",
            km.tipo::text AS "tipo!",
            km.referencia_documento,
            p.sku,
            p.nombre AS producto_nombre,
            km.package_uid,
            km.batch_number,
            km.cantidad,
            km.saldo_anterior,
            km.saldo_nuevo,
            km.costo_unitario,
            km.notas
        FROM public.kardex_movimientos km
        INNER JOIN public.almacenes a ON a.id = km.almacen_id
        LEFT JOIN public.sucursales s ON s.id = COALESCE(a.sucursal_id, a.id)
        INNER JOIN public.productos p ON p.id = km.producto_id
        WHERE (km.creado_en AT TIME ZONE 'UTC')::date BETWEEN $1 AND $2
          AND ($3::uuid IS NULL OR COALESCE(a.sucursal_id, a.id) = $3)
        ORDER BY km.id DESC
        LIMIT 1000
        "#,
        fecha_inicio,
        fecha_fin,
        q.sucursal_id
    )
    .fetch_all(&state.pool)
    .await
    .map_err(AppError::Database)?;

    Ok(Json(rows))
}
