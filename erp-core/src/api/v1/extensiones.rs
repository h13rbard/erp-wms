use crate::error::AppError;
use crate::AppState;
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ============================================================================
// 1. TRAZABILIDAD POR LOTE Y PACKAGE UID (ENTRADAS, TRASPASOS, VENTAS, MERMAS)
// ============================================================================

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TipoOperacionTrazable {
    EntradaAlmacen,
    TraspasoSalida,
    TraspasoEntrada,
    Venta,
    Merma, // WASTE
}

#[derive(Debug, Deserialize)]
pub struct MovimientoTrazableRequest {
    pub sucursal_id: Uuid,
    pub producto_id: Uuid,
    pub usuario_id: Uuid,
    pub tipo: TipoOperacionTrazable,
    pub referencia_documento: String,
    pub cantidad: Decimal,
    pub costo_unitario: Option<Decimal>,
    /// Opcional si opera por SKU genérico; requerido cuando el producto o captura usa etiqueta/RFID.
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub expiration_date: Option<NaiveDate>,
    pub notas: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MovimientoTrazableResponse {
    pub folio_operacion: Uuid,
    pub movimiento_id: i64,
    pub package_uid: Option<String>,
    pub saldo_nuevo_sucursal: Decimal,
    pub costo_promedio_resultante: Decimal,
    pub outbox_evento_id: i64,
}

// ============================================================================
// 2. INGESTA DE VENTAS DESDE POS EXTERNO (CSV / LÍNEAS -> KARDEX + OUTBOX)
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct LineaVentaPosInput {
    pub numero_linea: u32,
    pub ticket_ref: String,
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad: Decimal,
    pub precio_unitario: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct ImportarVentasPosRequest {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    pub nombre_archivo: Option<String>,
    /// SHA-256 hex (64 chars) del contenido crudo del CSV/archivo.
    pub archivo_sha256: String,
    /// Permite enviar líneas ya parseadas o CSV crudo en `csv_contenido`.
    pub csv_contenido: Option<String>,
    pub lineas: Option<Vec<LineaVentaPosInput>>,
}

#[derive(Debug, Serialize)]
pub struct ImportarVentasPosResponse {
    pub lote_importacion_id: Uuid,
    pub folio_operacion: Uuid,
    pub idempotente_omitido: bool,
    pub lineas_procesadas: usize,
    pub eventos_reabastecimiento_encolados: usize,
}

// ============================================================================
// 3. CONCILIACIÓN A 3 VÍAS (TEÓRICO KARDEX VS FÍSICO VS EXTERNO / METRC)
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct RegistroConteoFisicoInput {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad_fisica: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct RegistroInventarioExternoInput {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad_externa: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct EjecutarConciliacionTresViasRequest {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    pub origen_externo: Option<String>,
    pub conteo_fisico: Vec<RegistroConteoFisicoInput>,
    pub inventario_externo: Vec<RegistroInventarioExternoInput>,
}

#[derive(Debug, Serialize)]
pub struct DiscrepanciaTresViasItem {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub stock_teorico_kardex: Decimal,
    pub conteo_fisico: Decimal,
    pub inventario_externo: Decimal,
    pub diff_fisico_vs_teorico: Decimal,
    pub diff_externo_vs_teorico: Decimal,
    pub diff_fisico_vs_externo: Decimal,
}

#[derive(Debug, Serialize)]
pub struct EjecutarConciliacionTresViasResponse {
    pub conciliacion_id: Uuid,
    pub estado: String,
    pub total_lineas_evaluadas: usize,
    pub total_discrepancias: usize,
    pub alerta_outbox_emitida: bool,
    pub discrepancias: Vec<DiscrepanciaTresViasItem>,
}

// ============================================================================
// 4. CAPTURA RÁPIDA EN RÁFAGA (RFID / BARCODE / KEYBOARD WEDGE)
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct EscaneoRafagaRequest {
    pub sucursal_id: Uuid,
    pub usuario_id: Uuid,
    pub referencia_documento: String,
    /// Lista cruda de UIDs escaneados con pistola/lector (pueden venir duplicados o con espacios).
    pub package_uids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct EscaneoRafagaResponse {
    pub total_lecturas_recibidas: usize,
    pub uids_unicos_validos: usize,
    pub duplicados_en_rafaga: Vec<String>,
    pub uids_invalidos_o_fuera_de_sucursal: Vec<String>,
    pub movimientos_aplicados: usize,
}

// ============================================================================
// ROUTER Y FIRMAS DE HANDLERS (AXUM + SQLX)
// ============================================================================

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/inventario/movimientos-trazables", post(registrar_movimiento_trazable))
        .route("/imports/pos-sales", post(importar_ventas_pos))
        .route("/conciliaciones/tres-vias", post(ejecutar_conciliacion_tres_vias))
        .route("/traspasos/{traspaso_id}/recepcion-rafaga", post(recibir_traspaso_rafaga))
        .route("/conteos/ciclico-rafaga", post(registrar_conteo_ciclico_rafaga))
}

pub async fn registrar_movimiento_trazable(
    State(_state): State<AppState>,
    Json(_payload): Json<MovimientoTrazableRequest>,
) -> Result<Json<MovimientoTrazableResponse>, AppError> {
    todo!("Implementar transacción SQLx, validación de package_uid/estado, Kardex y outbox")
}

pub async fn importar_ventas_pos(
    State(_state): State<AppState>,
    Json(_payload): Json<ImportarVentasPosRequest>,
) -> Result<Json<ImportarVentasPosResponse>, AppError> {
    todo!("Implementar idempotencia por (sucursal_id, fecha_corte, archivo_sha256), descuento Kardex y evento outbox a n8n")
}

pub async fn ejecutar_conciliacion_tres_vias(
    State(_state): State<AppState>,
    Json(_payload): Json<EjecutarConciliacionTresViasRequest>,
) -> Result<Json<EjecutarConciliacionTresViasResponse>, AppError> {
    todo!("Implementar cruce Kardex vs conteo_fisico vs inventario_externo, persistencia y alerta outbox")
}

pub async fn recibir_traspaso_rafaga(
    State(_state): State<AppState>,
    axum::extract::Path(_traspaso_id): axum::extract::Path<Uuid>,
    Json(_payload): Json<EscaneoRafagaRequest>,
) -> Result<Json<EscaneoRafagaResponse>, AppError> {
    todo!("Implementar transición IN_TRANSIT -> RECEIVED por ráfaga de package_uid")
}

pub async fn registrar_conteo_ciclico_rafaga(
    State(_state): State<AppState>,
    Json(_payload): Json<EscaneoRafagaRequest>,
) -> Result<Json<EscaneoRafagaResponse>, AppError> {
    todo!("Implementar validación de duplicados/estado/sucursal para conteo cíclico en ráfaga")
}
