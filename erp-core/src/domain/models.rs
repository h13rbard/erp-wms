// src/domain/models.rs
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TipoMovimientoKardex {
    EntradaCompra,
    SalidaVenta,
    TraspasoSalida,
    TraspasoEntrada,
    AjustePositivo,
    AjusteNegativo,
    EntradaConversion,
    SalidaConversion,
    DevolucionCliente,
    DevolucionProveedor,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EstadoExistencia {
    pub cantidad: Decimal,
    pub costo_promedio: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultadoMovimiento {
    pub cantidad_movida: Decimal,
    pub saldo_anterior: Decimal,
    pub saldo_nuevo: Decimal,
    pub costo_unitario: Decimal,
    pub costo_promedio_resultante: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultadoConversion {
    pub salida_origen: ResultadoMovimiento,
    pub entrada_destino: ResultadoMovimiento,
    pub cantidad_convertida_destino: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegistroHistorialProducto {
    pub producto_id: Uuid,
    pub campo: String,
    pub valor_original: String,
    pub valor_nuevo: String,
    pub usuario_id: Uuid,
    pub registrado_en: DateTime<Utc>,
}
