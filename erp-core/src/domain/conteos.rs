use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct LecturaRafagaItem {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad_fisica: Decimal,
    /// Opcional: cantidad reportada en sistema externo (ej. Metrc) si se cruza en el mismo corte
    pub inventario_externo: Option<Decimal>,
    pub notas: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ProcesarConteoRafagaRequest {
    pub sucursal_id: Uuid,
    /// Almacén físico donde se realizó el conteo y donde impactará existencias_actuales / kardex_movimientos
    pub almacen_id: Uuid,
    pub usuario_id: Uuid,
    pub aprobado_por_id: Option<Uuid>,
    pub fecha_corte: Option<NaiveDate>,
    #[serde(default)]
    pub aplicar_ajustes_aprobados: bool,
    pub umbral_alerta_diferencia: Option<Decimal>,
    pub motivo_general: Option<String>,
    pub lecturas: Vec<LecturaRafagaItem>,
}

#[derive(Debug, Serialize)]
pub struct LineaResultadoConteo {
    pub linea_id: i64,
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub stock_teorico_kardex: Decimal,
    pub conteo_fisico: Decimal,
    pub diff_fisico_vs_teorico: Decimal,
    pub ajuste_aplicado: bool,
    pub kardex_movimiento_id: Option<i64>,
    pub alerta_generada: bool,
}

#[derive(Debug, Serialize)]
pub struct ProcesarConteoRafagaResponse {
    pub conciliacion_id: Uuid,
    pub folio_operacion: Uuid,
    pub sucursal_id: Uuid,
    pub almacen_id: Uuid,
    pub estado: String,
    pub total_lineas: usize,
    pub lineas_con_diferencia: usize,
    pub ajustes_aplicados: usize,
    pub alertas_outbox_emitidas: usize,
    pub procesado_en: DateTime<Utc>,
    pub detalles: Vec<LineaResultadoConteo>,
}

#[derive(Debug, Deserialize)]
pub struct AprobarConteoRequest {
    pub almacen_id: Uuid,
    pub aprobado_por_id: Uuid,
    /// Opcional: lista de IDs específicos de `conciliacion_tres_vias_lineas` a aprobar.
    /// Si se omite o viene vacío, aprueba todas las líneas con discrepancia pendiente.
    pub linea_ids: Option<Vec<i64>>,
    /// Si es true (por defecto), calcula la diferencia contra el stock vivo actual al momento
    /// de aprobar en lugar de usar el diff congelado al momento de capturar el conteo.
    #[serde(default = "default_true")]
    pub recalcular_contra_stock_actual: bool,
    pub motivo_aprobacion: Option<String>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize)]
pub struct AprobarConteoResponse {
    pub conciliacion_id: Uuid,
    pub folio_operacion: Uuid,
    pub almacen_id: Uuid,
    pub estado_anterior: String,
    pub estado_actual: String,
    pub lineas_aprobadas: usize,
    pub lineas_pendientes_restantes: i64,
    pub alertas_outbox_emitidas: usize,
    pub aprobado_en: DateTime<Utc>,
    pub detalles: Vec<LineaResultadoConteo>,
}
