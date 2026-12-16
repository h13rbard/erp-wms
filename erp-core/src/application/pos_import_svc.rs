use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashSet;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ErrorPosImportSvc {
    #[error("La sucursal {0} no existe o está inactiva")]
    SucursalNoValida(Uuid),
    #[error("No existe un almacén activo vinculado a la sucursal {0}")]
    AlmacenNoEncontrado(Uuid),
    #[error("El lote de ventas POS no contiene tickets")]
    LoteVacio,
    #[error("Ticket '{0}' no contiene líneas de venta")]
    TicketSinLineas(String),
    #[error("Cantidad inválida en ticket '{ticket_id}': debe ser mayor que cero")]
    CantidadInvalida { ticket_id: String },
    #[error("Producto no encontrado para ticket '{ticket_id}' (sku: {sku:?}, producto_id: {producto_id:?})")]
    ProductoNoEncontrado {
        ticket_id: String,
        sku: Option<String>,
        producto_id: Option<Uuid>,
    },
    #[error("package_uid inválido (excede 24 caracteres): '{0}'")]
    PackageUidInvalido(String),
    #[error("Paquete '{uid}' no encontrado o sin saldo suficiente en sucursal para ticket '{ticket_id}'")]
    PaqueteInsuficiente { ticket_id: String, uid: String },
    #[error("Stock insuficiente en almacén para producto {producto_id} (ticket '{ticket_id}'): disponible {disponible}, vendido {requerido}")]
    StockInsuficiente {
        ticket_id: String,
        producto_id: Uuid,
        disponible: Decimal,
        requerido: Decimal,
    },
    #[error("Error de base de datos en ingesta POS: {0}")]
    Db(#[from] sqlx::Error),
}

#[derive(Debug, Clone, Deserialize)]
pub struct LineaVentaPosInput {
    pub producto_id: Option<Uuid>,
    pub sku: Option<String>,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad: Decimal,
    pub precio_unitario: Option<Decimal>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TicketVentaPosInput {
    pub ticket_id: String,
    pub fecha_venta: Option<DateTime<Utc>>,
    pub lineas: Vec<LineaVentaPosInput>,
}

#[derive(Debug, Deserialize)]
pub struct ImportarVentasPosRequest {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    #[serde(default = "default_origen_pos")]
    pub sistema_pos: String,
    /// Si es true, omite tickets ya importados previamente en esta sucursal sin abortar el lote.
    #[serde(default = "default_true")]
    pub ignorar_tickets_duplicados: bool,
    pub tickets: Vec<TicketVentaPosInput>,
}

fn default_origen_pos() -> String {
    "POS_EXTERNO".to_string()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Serialize)]
pub struct TicketImportadoResumen {
    pub ticket_id: String,
    pub folio_operacion_kardex: Uuid,
    pub lineas_procesadas: usize,
    pub unidades_descontadas: Decimal,
}

#[derive(Debug, Serialize)]
pub struct ImportarVentasPosResponse {
    pub sucursal_id: Uuid,
    pub almacen_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub sistema_pos: String,
    pub tickets_recibidos: usize,
    pub tickets_procesados: usize,
    pub tickets_duplicados_omitidos: Vec<String>,
    pub total_lineas_kardex: usize,
    pub outbox_evento_emitido: bool,
    pub procesado_en: DateTime<Utc>,
    pub detalles: Vec<TicketImportadoResumen>,
}

pub async fn importar_ventas_pos_diarias(
    pool: &PgPool,
    req: ImportarVentasPosRequest,
) -> Result<ImportarVentasPosResponse, ErrorPosImportSvc> {
    if req.tickets.is_empty() {
        return Err(ErrorPosImportSvc::LoteVacio);
    }

    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    let sucursal_activa: Option<bool> = sqlx::query_scalar!(
        "SELECT activa FROM public.sucursales WHERE id = $1",
        req.sucursal_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    if sucursal_activa != Some(true) {
        return Err(ErrorPosImportSvc::SucursalNoValida(req.sucursal_id));
    }

    let almacen_id: Uuid = sqlx::query_scalar!(
        r#"
        SELECT id
        FROM public.almacenes
        WHERE activo = TRUE
          AND (sucursal_id = $1 OR ($1 = '11111111-1111-1111-1111-111111111111' AND id = $1))
        ORDER BY CASE WHEN tipo = 'GENERAL' THEN 0 ELSE 1 END, creado_en ASC
        LIMIT 1
        "#,
        req.sucursal_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(ErrorPosImportSvc::AlmacenNoEncontrado(req.sucursal_id))?;

    let tickets_recibidos = req.tickets.len();
    let mut tickets_vistos_lote: HashSet<String> = HashSet::new();
    let mut tickets_duplicados_omitidos: Vec<String> = Vec::new();
    let mut detalles: Vec<TicketImportadoResumen> = Vec::new();
    let mut total_lineas_kardex = 0usize;

    for ticket in req.tickets {
        let ticket_ref = ticket.ticket_id.trim().to_string();
        if ticket_ref.is_empty() || ticket.lineas.is_empty() {
            return Err(ErrorPosImportSvc::TicketSinLineas(ticket_ref));
        }

        // 1. Deduplicación dentro del mismo JSON y contra `kardex_movimientos`
        if !tickets_vistos_lote.insert(ticket_ref.clone()) {
            if req.ignorar_tickets_duplicados {
                tickets_duplicados_omitidos.push(ticket_ref);
                continue;
            }
        }

        let ya_existe: Option<i64> = sqlx::query_scalar!(
            r#"
            SELECT id
            FROM public.kardex_movimientos
            WHERE almacen_id = $1
              AND tipo = 'SALIDA_VENTA'::public.tipo_movimiento_kardex
              AND referencia_documento = $2
            LIMIT 1
            "#,
            almacen_id,
            ticket_ref
        )
        .fetch_optional(&mut *tx)
        .await?;

        if ya_existe.is_some() {
            if req.ignorar_tickets_duplicados {
                tickets_duplicados_omitidos.push(ticket_ref);
                continue;
            }
        }

        let folio_operacion = Uuid::now_v7();
        let mut unidades_ticket = Decimal::ZERO;
        let mut lineas_ticket = 0usize;

        for linea in ticket.lineas {
            if linea.cantidad <= Decimal::ZERO {
                return Err(ErrorPosImportSvc::CantidadInvalida {
                    ticket_id: ticket_ref,
                });
            }

            // 2. Resolver `producto_id` desde UUID o `sku`
            let producto_id = if let Some(pid) = linea.producto_id {
                let existe: Option<Uuid> = sqlx::query_scalar!(
                    "SELECT id FROM public.productos WHERE id = $1 AND activo = TRUE",
                    pid
                )
                .fetch_optional(&mut *tx)
                .await?;

                existe.ok_or(ErrorPosImportSvc::ProductoNoEncontrado {
                    ticket_id: ticket_ref.clone(),
                    sku: linea.sku.clone(),
                    producto_id: Some(pid),
                })?
            } else if let Some(ref sku_raw) = linea.sku {
                let sku_norm = sku_raw.trim();
                sqlx::query_scalar!(
                    "SELECT id FROM public.productos WHERE sku = $1 AND activo = TRUE LIMIT 1",
                    sku_norm
                )
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| ErrorPosImportSvc::ProductoNoEncontrado {
                    ticket_id: ticket_ref.clone(),
                    sku: Some(sku_norm.to_string()),
                    producto_id: None,
                })?
            } else {
                return Err(ErrorPosImportSvc::ProductoNoEncontrado {
                    ticket_id: ticket_ref,
                    sku: None,
                    producto_id: None,
                });
            };

            // 3. Si trae `package_uid` (etiqueta Metrc), bloquear y descontar `paquetes_inventario`
            let mut lote_final = linea
                .batch_number
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            let mut exp_date = None;

            if let Some(ref uid_raw) = linea.package_uid {
                let uid = uid_raw.trim().to_uppercase();
                if !uid.is_empty() {
                    if uid.len() > 24 {
                        return Err(ErrorPosImportSvc::PackageUidInvalido(uid));
                    }

                    let pkg = sqlx::query!(
                        r#"
                        SELECT producto_id, sucursal_actual_id, estado, cantidad_actual, batch_number, expiration_date
                        FROM public.paquetes_inventario
                        WHERE package_uid = $1
                        FOR UPDATE
                        "#,
                        uid
                    )
                    .fetch_optional(&mut *tx)
                    .await?;

                    let Some(p) = pkg else {
                        return Err(ErrorPosImportSvc::PaqueteInsuficiente {
                            ticket_id: ticket_ref,
                            uid,
                        });
                    };

                    if p.producto_id != producto_id
                        || p.sucursal_actual_id != Some(req.sucursal_id)
                        || p.estado != "DISPONIBLE"
                        || p.cantidad_actual < linea.cantidad
                    {
                        return Err(ErrorPosImportSvc::PaqueteInsuficiente {
                            ticket_id: ticket_ref,
                            uid,
                        });
                    }

                    let nuevo_saldo_pkg = p.cantidad_actual - linea.cantidad;
                    let nuevo_estado_pkg = if nuevo_saldo_pkg == Decimal::ZERO {
                        "VENDIDO"
                    } else {
                        "DISPONIBLE"
                    };

                    sqlx::query!(
                        r#"
                        UPDATE public.paquetes_inventario
                        SET cantidad_actual = $1,
                            estado = $2,
                            actualizado_en = NOW()
                        WHERE package_uid = $3
                        "#,
                        nuevo_saldo_pkg,
                        nuevo_estado_pkg,
                        uid
                    )
                    .execute(&mut *tx)
                    .await?;

                    if lote_final.is_none() && !p.batch_number.trim().is_empty() {
                        lote_final = Some(p.batch_number);
                    }
                    exp_date = p.expiration_date;
                }
            }

            // 4. Bloquear `existencias_actuales` y validar disponibilidad
            let ex_row = sqlx::query!(
                r#"
                SELECT cantidad_disponible, costo_promedio_ponderado
                FROM public.existencias_actuales
                WHERE almacen_id = $1 AND producto_id = $2
                FOR UPDATE
                "#,
                almacen_id,
                producto_id
            )
            .fetch_optional(&mut *tx)
            .await?;

            let (saldo_anterior, cpp_actual) = match ex_row {
                Some(r) => (r.cantidad_disponible, r.costo_promedio_ponderado),
                None => (Decimal::ZERO, Decimal::ZERO),
            };

            if saldo_anterior < linea.cantidad {
                return Err(ErrorPosImportSvc::StockInsuficiente {
                    ticket_id: ticket_ref,
                    producto_id,
                    disponible: saldo_anterior,
                    requerido: linea.cantidad,
                });
            }

            let saldo_nuevo = saldo_anterior - linea.cantidad;

            sqlx::query!(
                r#"
                UPDATE public.existencias_actuales
                SET cantidad_disponible = $1,
                    ultima_actualizacion = NOW()
                WHERE almacen_id = $2 AND producto_id = $3
                "#,
                saldo_nuevo,
                almacen_id,
                producto_id
            )
            .execute(&mut *tx)
            .await?;

            // 5. Registrar asiento inmutable `VENTA` en `kardex_movimientos`
            let nota_kardex = format!(
                "Ingesta venta POS ({}) | Corte: {}",
                req.sistema_pos.trim(),
                req.fecha_corte
            );

            let uid_para_kardex = linea
                .package_uid
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_uppercase);

            sqlx::query!(
                r#"
                INSERT INTO public.kardex_movimientos (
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
                    notas,
                    package_uid,
                    batch_number,
                    expiration_date
                )
                VALUES (
                    $1, $2, $3, $4,
                    'SALIDA_VENTA'::public.tipo_movimiento_kardex,
                    $5, $6, $7, $8, $9, $10, $11, $12, $13, $14
                )
                "#,
                folio_operacion,
                almacen_id,
                producto_id,
                req.usuario_id,
                ticket_ref,
                linea.cantidad,
                saldo_anterior,
                saldo_nuevo,
                cpp_actual,
                cpp_actual,
                nota_kardex,
                uid_para_kardex,
                lote_final,
                exp_date
            )
            .execute(&mut *tx)
            .await?;

            unidades_ticket += linea.cantidad;
            lineas_ticket += 1;
            total_lineas_kardex += 1;
        }

        detalles.push(TicketImportadoResumen {
            ticket_id: ticket_ref,
            folio_operacion_kardex: folio_operacion,
            lineas_procesadas: lineas_ticket,
            unidades_descontadas: unidades_ticket,
        });
    }

    // 6. Emitir resumen de ingesta POS en `outbox_eventos` para n8n / Metrc
    let outbox_evento_emitido = if !detalles.is_empty() {
        let payload_outbox = json!({
            "evento": "inventario.pos.ventas_importadas",
            "sucursal_id": req.sucursal_id,
            "almacen_id": almacen_id,
            "fecha_corte": req.fecha_corte,
            "sistema_pos": req.sistema_pos.trim(),
            "tickets_procesados": detalles.len(),
            "total_lineas_kardex": total_lineas_kardex,
            "tickets_duplicados_omitidos": tickets_duplicados_omitidos.len()
        });

        sqlx::query!(
            r#"
            INSERT INTO public.outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
            VALUES ('inventario.pos.corte', $1, 'PENDIENTE', 0, NOW())
            "#,
            payload_outbox
        )
        .execute(&mut *tx)
        .await?;

        true
    } else {
        false
    };

    let ahora = Utc::now();
    tx.commit().await?;

    Ok(ImportarVentasPosResponse {
        sucursal_id: req.sucursal_id,
        almacen_id,
        fecha_corte: req.fecha_corte,
        sistema_pos: req.sistema_pos.trim().to_string(),
        tickets_recibidos,
        tickets_procesados: detalles.len(),
        tickets_duplicados_omitidos,
        total_lineas_kardex,
        outbox_evento_emitido,
        procesado_en: ahora,
        detalles,
    })
}
