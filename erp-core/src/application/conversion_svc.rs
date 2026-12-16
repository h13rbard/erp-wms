// src/application/conversion_svc.rs
use crate::domain::kardex_engine::{calcular_conversion, ErrorDominioKardex};
use crate::domain::models::{ResultadoConversion, TipoMovimientoKardex};
use crate::infrastructure::repositories::kardex_repo::{
    encolar_evento_outbox, obtener_estado_para_actualizar, registrar_movimiento_kardex,
    upsert_existencia_actual, MovimientoKardexRow, NuevoMovimientoKardex,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize)]
pub struct ComandoConversion {
    pub almacen_id: Uuid,
    pub producto_origen_id: Uuid,
    pub producto_destino_id: Uuid,
    pub usuario_id: Uuid,
    pub referencia_documento: String,
    pub cantidad_a_convertir: Decimal,
    pub factor1: Decimal,
    pub factor2: Decimal,
    pub operador: i32,
    pub notas: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RespuestaConversion {
    pub folio_operacion: Uuid,
    pub evento_outbox_id: Uuid,
    pub cantidad_convertida_destino: Decimal,
    pub movimiento_salida: MovimientoKardexRow,
    pub movimiento_entrada: MovimientoKardexRow,
    pub detalle: ResultadoConversion,
}

#[derive(Debug, Error)]
pub enum ErrorConversionSvc {
    #[error("El producto origen y el producto destino deben ser distintos")]
    MismoProducto,
    #[error("Error de regla de negocio en Kardex: {0}")]
    Dominio(#[from] ErrorDominioKardex),
    #[error("Error de base de datos: {0}")]
    Db(#[from] sqlx::Error),
    #[error("Error al serializar payload de outbox: {0}")]
    Serializacion(#[from] serde_json::Error),
}

pub async fn ejecutar_conversion(
    pool: &PgPool,
    cmd: ComandoConversion,
) -> Result<RespuestaConversion, ErrorConversionSvc> {
    if cmd.producto_origen_id == cmd.producto_destino_id {
        return Err(ErrorConversionSvc::MismoProducto);
    }

    let mut tx = pool.begin().await?;

    // Bloqueo en orden canónico por UUID para minimizar contención/deadlocks
    let (estado_origen, estado_destino) = if cmd.producto_origen_id < cmd.producto_destino_id {
        let orig = obtener_estado_para_actualizar(&mut tx, cmd.almacen_id, cmd.producto_origen_id).await?;
        let dest = obtener_estado_para_actualizar(&mut tx, cmd.almacen_id, cmd.producto_destino_id).await?;
        (orig, dest)
    } else {
        let dest = obtener_estado_para_actualizar(&mut tx, cmd.almacen_id, cmd.producto_destino_id).await?;
        let orig = obtener_estado_para_actualizar(&mut tx, cmd.almacen_id, cmd.producto_origen_id).await?;
        (orig, dest)
    };

    let resultado = calcular_conversion(
        &estado_origen,
        &estado_destino,
        cmd.cantidad_a_convertir,
        cmd.factor1,
        cmd.factor2,
        cmd.operador,
    )?;

    let folio_operacion = Uuid::now_v7();
    let notas_ref = cmd.notas.as_deref();

    let movimiento_salida = registrar_movimiento_kardex(
        &mut tx,
        NuevoMovimientoKardex {
            folio_operacion,
            almacen_id: cmd.almacen_id,
            producto_id: cmd.producto_origen_id,
            usuario_id: cmd.usuario_id,
            tipo: TipoMovimientoKardex::SalidaConversion,
            referencia_documento: &cmd.referencia_documento,
            resultado: &resultado.salida_origen,
            notas: notas_ref,
        },
    )
    .await?;

    let movimiento_entrada = registrar_movimiento_kardex(
        &mut tx,
        NuevoMovimientoKardex {
            folio_operacion,
            almacen_id: cmd.almacen_id,
            producto_id: cmd.producto_destino_id,
            usuario_id: cmd.usuario_id,
            tipo: TipoMovimientoKardex::EntradaConversion,
            referencia_documento: &cmd.referencia_documento,
            resultado: &resultado.entrada_destino,
            notas: notas_ref,
        },
    )
    .await?;

    upsert_existencia_actual(
        &mut tx,
        cmd.almacen_id,
        cmd.producto_origen_id,
        resultado.salida_origen.saldo_nuevo,
        resultado.salida_origen.costo_promedio_resultante,
    )
    .await?;

    upsert_existencia_actual(
        &mut tx,
        cmd.almacen_id,
        cmd.producto_destino_id,
        resultado.entrada_destino.saldo_nuevo,
        resultado.entrada_destino.costo_promedio_resultante,
    )
    .await?;

    let payload = serde_json::to_value(serde_json::json!({
        "folio_operacion": folio_operacion,
        "almacen_id": cmd.almacen_id,
        "producto_origen_id": cmd.producto_origen_id,
        "producto_destino_id": cmd.producto_destino_id,
        "usuario_id": cmd.usuario_id,
        "referencia_documento": cmd.referencia_documento,
        "cantidad_convertida_origen": resultado.salida_origen.cantidad_movida,
        "cantidad_convertida_destino": resultado.cantidad_convertida_destino,
        "saldo_nuevo_origen": resultado.salida_origen.saldo_nuevo,
        "costo_promedio_nuevo_origen": resultado.salida_origen.costo_promedio_resultante,
        "saldo_nuevo_destino": resultado.entrada_destino.saldo_nuevo,
        "costo_promedio_nuevo_destino": resultado.entrada_destino.costo_promedio_resultante,
        "notas": cmd.notas,
    }))?;

    let evento_outbox_id =
        encolar_evento_outbox(&mut tx, "inventario.conversion.realizada", payload).await?;

    tx.commit().await?;

    Ok(RespuestaConversion {
        folio_operacion,
        evento_outbox_id,
        cantidad_convertida_destino: resultado.cantidad_convertida_destino,
        movimiento_salida,
        movimiento_entrada,
        detalle: resultado,
    })
}
