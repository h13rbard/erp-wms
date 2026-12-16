use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ErrorMovimientoTrazableSvc {
    #[error("La sucursal {0} no existe o está inactiva")]
    SucursalNoValida(Uuid),
    #[error("No existe un almacén activo vinculado a la sucursal {0}")]
    AlmacenNoEncontrado(Uuid),
    #[error("La cantidad debe ser mayor que cero")]
    CantidadInvalida,
    #[error("package_uid inválido (vacío o mayor a 24 caracteres): '{0}'")]
    PackageUidInvalido(String),
    #[error("El movimiento con package_uid requiere `batch_number`")]
    BatchNumberRequerido,
    #[error("La entrada a almacén con package_uid requiere `costo_unitario` mayor o igual a cero")]
    CostoEntradaRequerido,
    #[error("El paquete '{0}' ya existe en el sistema")]
    PackageUidDuplicado(String),
    #[error("El paquete '{0}' no existe")]
    PackageUidNoEncontrado(String),
    #[error("El paquete '{0}' está en estado '{1}' y no permite la operación solicitada")]
    EstadoPaqueteInvalido(String, String),
    #[error("El paquete '{0}' no pertenece a la sucursal {1}")]
    SucursalPaqueteIncorrecta(String, Uuid),
    #[error("Existencia insuficiente en paquete '{0}': disponible {1}, solicitado {2}")]
    SaldoPaqueteInsuficiente(String, Decimal, Decimal),
    #[error("Error de base de datos en movimiento trazable: {0}")]
    Db(#[from] sqlx::Error),
    #[error("Error serializando payload de outbox: {0}")]
    Serializacion(#[from] serde_json::Error),
    #[error("El producto {0} requiere trazabilidad por package_uid y batch_number")]
    ProductoRequiereTrazabilidad(Uuid),
    #[error("La merma/destrucción requiere especificar un motivo detallado en `notas` (mínimo 5 caracteres)")]
    MotivoMermaRequerido,
    #[error("Stock insuficiente en almacén para producto {producto_id}: disponible {disponible}, solicitado {requerido}")]
    SaldoAlmacenInsuficiente {
        producto_id: Uuid,
        disponible: Decimal,
        requerido: Decimal,
    },
    #[error("La recepción debe incluir al menos un paquete o renglón")]
    RecepcionVacia,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TipoMovimientoTrazable {
    EntradaAlmacen,
    Venta,
    Merma,
}

#[derive(Debug, Deserialize)]
pub struct RegistrarMovimientoTrazableRequest {
    pub sucursal_id: Uuid,
    pub producto_id: Uuid,
    pub usuario_id: Uuid,
    pub tipo: TipoMovimientoTrazable,
    pub referencia_documento: String,
    pub cantidad: Decimal,
    pub costo_unitario: Option<Decimal>,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub expiration_date: Option<NaiveDate>,
    pub notas: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RegistrarMovimientoTrazableResponse {
    pub folio_operacion: Uuid,
    pub movimiento_id: i64,
    pub almacen_id: Uuid,
    pub tipo: TipoMovimientoTrazable,
    pub package_uid: Option<String>,
    pub estado_paquete: Option<String>,
    pub saldo_anterior_almacen: Decimal,
    pub saldo_nuevo_almacen: Decimal,
    pub costo_promedio_resultante: Decimal,
    pub outbox_evento_id: Uuid,
}

#[derive(Debug, Serialize)]
struct EventoMovimientoTrazableOutbox<'a> {
    evento: &'static str,
    folio_operacion: Uuid,
    movimiento_id: i64,
    sucursal_id: Uuid,
    almacen_id: Uuid,
    producto_id: Uuid,
    tipo: TipoMovimientoTrazable,
    referencia_documento: &'a str,
    cantidad: Decimal,
    saldo_nuevo_almacen: Decimal,
    costo_promedio_resultante: Decimal,
    package_uid: Option<&'a str>,
    batch_number: Option<&'a str>,
    expiration_date: Option<NaiveDate>,
}

pub async fn registrar_movimiento_trazable(
    pool: &PgPool,
    req: RegistrarMovimientoTrazableRequest,
) -> Result<RegistrarMovimientoTrazableResponse, ErrorMovimientoTrazableSvc> {
    if req.cantidad <= Decimal::ZERO {
        return Err(ErrorMovimientoTrazableSvc::CantidadInvalida);
    }

    let uid_opt = normalizar_uid(req.package_uid.as_deref())?;
    let lote_opt = req
        .batch_number
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    if uid_opt.is_some() && lote_opt.is_none() {
        return Err(ErrorMovimientoTrazableSvc::BatchNumberRequerido);
    }

    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    let sucursal_activa: Option<bool> = sqlx::query_scalar!(
        "SELECT activa FROM sucursales WHERE id = $1",
        req.sucursal_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    if sucursal_activa != Some(true) {
        return Err(ErrorMovimientoTrazableSvc::SucursalNoValida(req.sucursal_id));
    }

    let almacen_id: Uuid = sqlx::query_scalar!(
        r#"
        SELECT id
        FROM almacenes
        WHERE activo = TRUE
          AND (sucursal_id = $1 OR ($1 = '11111111-1111-1111-1111-111111111111' AND id = $1))
        ORDER BY CASE WHEN tipo = 'GENERAL' THEN 0 ELSE 1 END, creado_en ASC
        LIMIT 1
        "#,
        req.sucursal_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(ErrorMovimientoTrazableSvc::AlmacenNoEncontrado(req.sucursal_id))?;

    let actual = sqlx::query!(
        r#"
        SELECT cantidad_disponible, costo_promedio_ponderado
        FROM existencias_actuales
        WHERE almacen_id = $1 AND producto_id = $2
        FOR UPDATE
        "#,
        almacen_id,
        req.producto_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    // 1. Validar que el producto exista, esté activo, no esté dado de baja y sea inventariable
    let prod_info = sqlx::query!(
        r#"
        SELECT
            p.activo,
            p.baja,
            p.es_inventariable,
            EXISTS(
                SELECT 1
                FROM public.paquetes_inventario pi
                WHERE pi.producto_id = p.id
            ) AS "tiene_paquetes_trazables!"
        FROM public.productos p
        WHERE p.id = $1
        "#,
        req.producto_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(prod) = prod_info else {
        return Err(ErrorMovimientoTrazableSvc::ProductoRequiereTrazabilidad(req.producto_id));
    };

    if !prod.activo || prod.baja || !prod.es_inventariable {
        return Err(ErrorMovimientoTrazableSvc::ProductoRequiereTrazabilidad(req.producto_id));
    }

    // Si es una salida (Venta/Merma) de un producto que ya opera con paquetes UID en el sistema, exigir package_uid
    if matches!(
        req.tipo,
        TipoMovimientoTrazable::Venta | TipoMovimientoTrazable::Merma
    ) && prod.tiene_paquetes_trazables
        && uid_opt.is_none()
    {
        return Err(ErrorMovimientoTrazableSvc::ProductoRequiereTrazabilidad(req.producto_id));
    }

    let (saldo_anterior, costo_promedio_anterior) = match actual {
        Some(r) => (r.cantidad_disponible, r.costo_promedio_ponderado),
        None => (Decimal::ZERO, Decimal::ZERO),
    };

    let (
        tipo_kardex_sql,
        saldo_nuevo,
        costo_unitario_mov,
        costo_promedio_nuevo,
        estado_paquete_resp,
    ) = match req.tipo {
        TipoMovimientoTrazable::EntradaAlmacen => {
            let costo_entrada = match req.costo_unitario {
                Some(c) if c >= Decimal::ZERO => c,
                Some(_) => return Err(ErrorMovimientoTrazableSvc::CostoEntradaRequerido),
                None => {
                    if uid_opt.is_some() {
                        return Err(ErrorMovimientoTrazableSvc::CostoEntradaRequerido);
                    }
                    costo_promedio_anterior
                }
            };

            let estado_pkg = if let Some(ref uid) = uid_opt {
                let lote_val = lote_opt.as_deref().unwrap_or("");
                let existe: Option<String> = sqlx::query_scalar!(
                    "SELECT package_uid FROM paquetes_inventario WHERE package_uid = $1",
                    uid
                )
                .fetch_optional(&mut *tx)
                .await?;

                if existe.is_some() {
                    return Err(ErrorMovimientoTrazableSvc::PackageUidDuplicado(uid.clone()));
                }

                sqlx::query!(
                    r#"
                    INSERT INTO paquetes_inventario (
                        package_uid, producto_id, batch_number, expiration_date,
                        sucursal_actual_id, estado, cantidad_actual, costo_unitario
                    )
                    VALUES ($1, $2, $3, $4, $5, 'DISPONIBLE', $6, $7)
                    "#,
                    uid,
                    req.producto_id,
                    lote_val,
                    req.expiration_date,
                    req.sucursal_id,
                    req.cantidad,
                    costo_entrada
                )
                .execute(&mut *tx)
                .await?;

                Some("DISPONIBLE".to_string())
            } else {
                None
            };

            let nuevo_saldo = saldo_anterior + req.cantidad;
            let nuevo_cpp = if nuevo_saldo > Decimal::ZERO {
                let valor_ant = saldo_anterior.max(Decimal::ZERO) * costo_promedio_anterior;
                let valor_ent = req.cantidad * costo_entrada;
                ((valor_ant + valor_ent) / nuevo_saldo).round_dp(4)
            } else {
                costo_entrada.round_dp(4)
            };

            (
                "ENTRADA_COMPRA",
                nuevo_saldo,
                costo_entrada,
                nuevo_cpp,
                estado_pkg,
            )
        }

        TipoMovimientoTrazable::Venta | TipoMovimientoTrazable::Merma => {
            let (costo_pkg, estado_pkg) = if let Some(ref uid) = uid_opt {
                let pkg = sqlx::query!(
                    r#"
                    SELECT producto_id, sucursal_actual_id, estado, cantidad_actual, costo_unitario
                    FROM paquetes_inventario
                    WHERE package_uid = $1
                    FOR UPDATE
                    "#,
                    uid
                )
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| ErrorMovimientoTrazableSvc::PackageUidNoEncontrado(uid.clone()))?;

                if pkg.estado != "DISPONIBLE" {
                    return Err(ErrorMovimientoTrazableSvc::EstadoPaqueteInvalido(
                        uid.clone(),
                        pkg.estado,
                    ));
                }

                if pkg.sucursal_actual_id != Some(req.sucursal_id) {
                    return Err(ErrorMovimientoTrazableSvc::SucursalPaqueteIncorrecta(
                        uid.clone(),
                        req.sucursal_id,
                    ));
                }

                if pkg.cantidad_actual < req.cantidad {
                    return Err(ErrorMovimientoTrazableSvc::SaldoPaqueteInsuficiente(
                        uid.clone(),
                        pkg.cantidad_actual,
                        req.cantidad,
                    ));
                }

                let restante = pkg.cantidad_actual - req.cantidad;
                let estado_final_str = if restante == Decimal::ZERO {
                    match req.tipo {
                        TipoMovimientoTrazable::Venta => "VENDIDO",
                        TipoMovimientoTrazable::Merma => "MERMA",
                        TipoMovimientoTrazable::EntradaAlmacen => unreachable!(),
                    }
                } else {
                    "DISPONIBLE"
                };

                sqlx::query!(
                    r#"
                    UPDATE paquetes_inventario
                    SET cantidad_actual = $1,
                        estado = $2,
                        actualizado_en = NOW()
                    WHERE package_uid = $3
                    "#,
                    restante,
                    estado_final_str,
                    uid
                )
                .execute(&mut *tx)
                .await?;

                (pkg.costo_unitario, Some(estado_final_str.to_string()))
            } else {
                (costo_promedio_anterior, None)
            };

            if saldo_anterior < req.cantidad {
                return Err(ErrorMovimientoTrazableSvc::SaldoAlmacenInsuficiente {
                    producto_id: req.producto_id,
                    disponible: saldo_anterior,
                    requerido: req.cantidad,
                });
            }

            let nuevo_saldo = saldo_anterior - req.cantidad;
            let costo_salida = req.costo_unitario.unwrap_or(if costo_pkg > Decimal::ZERO {
                costo_pkg
            } else {
                costo_promedio_anterior
            });

            let tipo_kardex = match req.tipo {
                TipoMovimientoTrazable::Venta => "SALIDA_VENTA",
                TipoMovimientoTrazable::Merma => "AJUSTE_NEGATIVO",
                TipoMovimientoTrazable::EntradaAlmacen => unreachable!(),
            };

            (
                tipo_kardex,
                nuevo_saldo,
                costo_salida,
                costo_promedio_anterior,
                estado_pkg,
            )
        }
    };

    sqlx::query!(
        r#"
        INSERT INTO existencias_actuales (
            almacen_id, producto_id, cantidad_disponible, costo_promedio_ponderado, ultima_actualizacion
        )
        VALUES ($1, $2, $3, $4, NOW())
        ON CONFLICT (almacen_id, producto_id)
        DO UPDATE SET
            cantidad_disponible = EXCLUDED.cantidad_disponible,
            costo_promedio_ponderado = EXCLUDED.costo_promedio_ponderado,
            ultima_actualizacion = NOW()
        "#,
        almacen_id,
        req.producto_id,
        saldo_nuevo,
        costo_promedio_nuevo
    )
    .execute(&mut *tx)
    .await?;

    let folio_operacion = Uuid::now_v7();
    let ref_doc = req.referencia_documento.trim();
    let notas_final = match req.tipo {
        TipoMovimientoTrazable::Merma => {
            let base = req.notas.as_deref().unwrap_or("Merma registrada (WASTE)");
            format!("[WASTE] {base}")
        }
        _ => req.notas.clone().unwrap_or_default(),
    };

    let movimiento_id: i64 = sqlx::query_scalar!(
        r#"
        INSERT INTO kardex_movimientos (
            folio_operacion, almacen_id, producto_id, usuario_id,
            tipo, referencia_documento, cantidad,
            saldo_anterior, saldo_nuevo,
            costo_unitario, costo_promedio_resultante,
            notas, package_uid, batch_number, expiration_date
        )
        VALUES (
            $1, $2, $3, $4,
            $5::text::public.tipo_movimiento_kardex,
            $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
        )
        RETURNING id
        "#,
        folio_operacion,
        almacen_id,
        req.producto_id,
        req.usuario_id,
        tipo_kardex_sql,
        ref_doc,
        req.cantidad,
        saldo_anterior,
        saldo_nuevo,
        costo_unitario_mov,
        costo_promedio_nuevo,
        notas_final,
        uid_opt.as_deref(),
        lote_opt.as_deref(),
        req.expiration_date
    )
    .fetch_one(&mut *tx)
    .await?;

    let topico_outbox = match req.tipo {
        TipoMovimientoTrazable::Merma => "inventario.merma.registrada",
        TipoMovimientoTrazable::Venta => "inventario.venta.registrada",
        TipoMovimientoTrazable::EntradaAlmacen => "inventario.entrada.registrada",
    };

    let evento_outbox = EventoMovimientoTrazableOutbox {
        evento: topico_outbox,
        folio_operacion,
        movimiento_id,
        sucursal_id: req.sucursal_id,
        almacen_id,
        producto_id: req.producto_id,
        tipo: req.tipo,
        referencia_documento: ref_doc,
        cantidad: req.cantidad,
        saldo_nuevo_almacen: saldo_nuevo,
        costo_promedio_resultante: costo_promedio_nuevo,
        package_uid: uid_opt.as_deref(),
        batch_number: lote_opt.as_deref(),
        expiration_date: req.expiration_date,
    };

    let outbox_evento_id: Uuid = sqlx::query_scalar!(
        r#"
        INSERT INTO outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
        VALUES ($1, $2, 'PENDIENTE'::public.estado_outbox, 0, NOW())
        RETURNING id
        "#,
        topico_outbox,
        serde_json::to_value(&evento_outbox)?
    )
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(RegistrarMovimientoTrazableResponse {
        folio_operacion,
        movimiento_id,
        almacen_id,
        tipo: req.tipo,
        package_uid: uid_opt,
        estado_paquete: estado_paquete_resp,
        saldo_anterior_almacen: saldo_anterior,
        saldo_nuevo_almacen: saldo_nuevo,
        costo_promedio_resultante: costo_promedio_nuevo,
        outbox_evento_id,
    })
}

fn normalizar_uid(raw: Option<&str>) -> Result<Option<String>, ErrorMovimientoTrazableSvc> {
    let Some(s) = raw else {
        return Ok(None);
    };
    let norm = s.trim().to_uppercase();
    if norm.is_empty() {
        return Ok(None);
    }
    if norm.len() > 24 {
        return Err(ErrorMovimientoTrazableSvc::PackageUidInvalido(norm));
    }
    Ok(Some(norm))
}

#[derive(Debug, Deserialize)]
pub struct ItemRecepcionProveedorInput {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub expiration_date: Option<NaiveDate>,
    pub cantidad: Decimal,
    pub costo_unitario: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct RecepcionProveedorRequest {
    pub sucursal_id: Uuid,
    pub usuario_id: Uuid,
    pub referencia_documento: String,
    pub notas: Option<String>,
    pub items: Vec<ItemRecepcionProveedorInput>,
}

#[derive(Debug, Serialize)]
pub struct RecepcionProveedorResponse {
    pub folio_operacion: Uuid,
    pub sucursal_id: Uuid,
    pub referencia_documento: String,
    pub items_procesados: usize,
    pub unidades_totales_ingresadas: Decimal,
    pub movimientos_ids: Vec<i64>,
}

pub async fn registrar_recepcion_proveedor(
    pool: &PgPool,
    req: RecepcionProveedorRequest,
) -> Result<RecepcionProveedorResponse, ErrorMovimientoTrazableSvc> {
    if req.items.is_empty() {
        return Err(ErrorMovimientoTrazableSvc::RecepcionVacia);
    }

    let folio_lote = Uuid::now_v7();
    let mut movimientos_ids = Vec::with_capacity(req.items.len());
    let mut unidades_totales = Decimal::ZERO;

    for item in req.items {
        let resp = registrar_movimiento_trazable(
            pool,
            RegistrarMovimientoTrazableRequest {
                sucursal_id: req.sucursal_id,
                producto_id: item.producto_id,
                usuario_id: req.usuario_id,
                tipo: TipoMovimientoTrazable::EntradaAlmacen,
                referencia_documento: req.referencia_documento.clone(),
                cantidad: item.cantidad,
                costo_unitario: Some(item.costo_unitario),
                package_uid: item.package_uid,
                batch_number: item.batch_number,
                expiration_date: item.expiration_date,
                notas: req.notas.clone(),
            },
        )
        .await?;

        unidades_totales += item.cantidad;
        movimientos_ids.push(resp.movimiento_id);
    }

    Ok(RecepcionProveedorResponse {
        folio_operacion: folio_lote,
        sucursal_id: req.sucursal_id,
        referencia_documento: req.referencia_documento.trim().to_string(),
        items_procesados: movimientos_ids.len(),
        unidades_totales_ingresadas: unidades_totales,
        movimientos_ids,
    })
}
