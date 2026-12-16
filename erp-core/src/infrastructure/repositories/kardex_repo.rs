// src/infrastructure/repositories/kardex_repo.rs
use crate::domain::models::{EstadoExistencia, ResultadoMovimiento, TipoMovimientoKardex};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

#[derive(Debug, Clone, FromRow, Serialize)]
pub struct MovimientoKardexRow {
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
    pub creado_en: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NuevoMovimientoKardex<'a> {
    pub folio_operacion: Uuid,
    pub almacen_id: Uuid,
    pub producto_id: Uuid,
    pub usuario_id: Uuid,
    pub tipo: TipoMovimientoKardex,
    pub referencia_documento: &'a str,
    pub resultado: &'a ResultadoMovimiento,
    pub notas: Option<&'a str>,
}

impl TipoMovimientoKardex {
    pub fn as_db_str(&self) -> &'static str {
        match self {
            Self::EntradaCompra => "ENTRADA_COMPRA",
            Self::SalidaVenta => "SALIDA_VENTA",
            Self::TraspasoSalida => "TRASPASO_SALIDA",
            Self::TraspasoEntrada => "TRASPASO_ENTRADA",
            Self::AjustePositivo => "AJUSTE_POSITIVO",
            Self::AjusteNegativo => "AJUSTE_NEGATIVO",
            Self::EntradaConversion => "ENTRADA_CONVERSION",
            Self::SalidaConversion => "SALIDA_CONVERSION",
            Self::DevolucionCliente => "DEVOLUCION_CLIENTE",
            Self::DevolucionProveedor => "DEVOLUCION_PROVEEDOR",
        }
    }
}

/// Obtiene y bloquea (`FOR UPDATE`) la existencia y costo promedio ponderado
/// de un producto en un almacén dentro de una transacción.
pub async fn obtener_estado_para_actualizar(
    tx: &mut PgConnection,
    almacen_id: Uuid,
    producto_id: Uuid,
) -> Result<EstadoExistencia, sqlx::Error> {
    let fila: Option<(Decimal, Decimal)> = sqlx::query_as(
        r#"
        SELECT cantidad_disponible, costo_promedio_ponderado
        FROM existencias_actuales
        WHERE almacen_id = $1 AND producto_id = $2
        FOR UPDATE
        "#,
    )
    .bind(almacen_id)
    .bind(producto_id)
    .fetch_optional(&mut *tx)
    .await?;

    Ok(match fila {
        Some((cantidad_disponible, costo_promedio_ponderado)) => EstadoExistencia {
            cantidad: cantidad_disponible,
            costo_promedio: costo_promedio_ponderado,
        },
        None => EstadoExistencia {
            cantidad: Decimal::ZERO,
            costo_promedio: Decimal::ZERO,
        },
    })
}

/// Actualiza o inserta (`UPSERT`) `cantidad_disponible` y `costo_promedio_ponderado`
/// en `existencias_actuales` (redondeando a 4 decimales para calzar con `numeric(14,4)`).
pub async fn upsert_existencia_actual(
    tx: &mut PgConnection,
    almacen_id: Uuid,
    producto_id: Uuid,
    cantidad_disponible: Decimal,
    costo_promedio_ponderado: Decimal,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        INSERT INTO existencias_actuales (
            almacen_id,
            producto_id,
            cantidad_disponible,
            costo_promedio_ponderado,
            ultima_actualizacion
        )
        VALUES ($1, $2, $3, $4, NOW())
        ON CONFLICT (almacen_id, producto_id)
        DO UPDATE SET
            cantidad_disponible = EXCLUDED.cantidad_disponible,
            costo_promedio_ponderado = EXCLUDED.costo_promedio_ponderado,
            ultima_actualizacion = NOW()
        "#,
    )
    .bind(almacen_id)
    .bind(producto_id)
    .bind(cantidad_disponible.round_dp(4))
    .bind(costo_promedio_ponderado.round_dp(4))
    .execute(&mut *tx)
    .await?;

    Ok(())
}

/// Inserta un movimiento inmutable en `kardex_movimientos` (protegido por `trg_kardex_inmutable`).
pub async fn registrar_movimiento_kardex(
    tx: &mut PgConnection,
    mov: NuevoMovimientoKardex<'_>,
) -> Result<MovimientoKardexRow, sqlx::Error> {
    sqlx::query_as::<_, MovimientoKardexRow>(
        r#"
        INSERT INTO kardex_movimientos (
            folio_operacion,
            almacen_id,
            producto_id,
            usuario_id,
            tipo,
            referencia_documento,
            cantidad,
            saldo_anterior,
            saldo_nuevo,
            costo_unitario,
            costo_promedio_resultante,
            notas
        )
        VALUES ($1, $2, $3, $4, $5::text::tipo_movimiento_kardex, $6, $7, $8, $9, $10, $11, $12)
        RETURNING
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
            notas,
            creado_en
        "#,
    )
    .bind(mov.folio_operacion)
    .bind(mov.almacen_id)
    .bind(mov.producto_id)
    .bind(mov.usuario_id)
    .bind(mov.tipo.as_db_str())
    .bind(mov.referencia_documento)
    .bind(mov.resultado.cantidad_movida.round_dp(4))
    .bind(mov.resultado.saldo_anterior.round_dp(4))
    .bind(mov.resultado.saldo_nuevo.round_dp(4))
    .bind(mov.resultado.costo_unitario.round_dp(4))
    .bind(mov.resultado.costo_promedio_resultante.round_dp(4))
    .bind(mov.notas)
    .fetch_one(&mut *tx)
    .await
}

/// Encola un evento en `outbox_eventos` dentro de la misma transacción del Kardex.
pub async fn encolar_evento_outbox(
    tx: &mut PgConnection,
    topico: &str,
    payload: serde_json::Value,
) -> Result<Uuid, sqlx::Error> {
    let (evento_id,): (Uuid,) = sqlx::query_as(
        r#"
        INSERT INTO outbox_eventos (topico, payload)
        VALUES ($1, $2)
        RETURNING id
        "#,
    )
    .bind(topico)
    .bind(payload)
    .fetch_one(&mut *tx)
    .await?;

    Ok(evento_id)
}

/// Lista los movimientos de un producto en un almacén ordenados del más reciente al más antiguo.
pub async fn listar_kardex_por_almacen(
    tx: &mut PgConnection,
    almacen_id: Uuid,
    producto_id: Uuid,
    limite: i64,
) -> Result<Vec<MovimientoKardexRow>, sqlx::Error> {
    sqlx::query_as::<_, MovimientoKardexRow>(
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
            notas,
            creado_en
        FROM kardex_movimientos
        WHERE almacen_id = $1 AND producto_id = $2
        ORDER BY id DESC
        LIMIT $3
        "#,
    )
    .bind(almacen_id)
    .bind(producto_id)
    .bind(limite)
    .fetch_all(&mut *tx)
    .await
}
