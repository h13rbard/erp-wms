use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ErrorTraspasosSvc {
    #[error("Las sucursales de origen y destino deben ser distintas")]
    SucursalesIguales,
    #[error("La sucursal {0} no existe o está inactiva")]
    SucursalNoValida(Uuid),
    #[error("No existe un almacén activo vinculado a la sucursal {0}")]
    AlmacenNoEncontrado(Uuid),
    #[error("El traspaso {0} no existe")]
    TraspasoNoEncontrado(Uuid),
    #[error("El traspaso {0} tiene estado '{1}'; se esperaba '{2}'")]
    EstadoTraspasoInvalido(Uuid, String, &'static str),
    #[error("La sucursal {0} no coincide con el destino esperado {1} del traspaso")]
    SucursalDestinoIncorrecta(Uuid, Uuid),
    #[error("El traspaso debe incluir al menos un ítem")]
    SinItemsTraspaso,
    #[error("Cantidad inválida en ítem: debe ser mayor que cero")]
    CantidadInvalida,
    #[error("package_uid inválido (vacío o mayor a 24 caracteres): '{0}'")]
    PackageUidInvalido(String),
    #[error("El paquete '{0}' no existe o no pertenece a la sucursal origen / estado DISPONIBLE")]
    PaqueteNoDisponibleEnOrigen(String),
    #[error("El paquete '{0}' no pertenece a este traspaso o no está EN_TRANSITO")]
    PaqueteNoCorrespondeATraspaso(String),
    #[error("Error de base de datos en traspasos: {0}")]
    Db(#[from] sqlx::Error),
    #[error("Error serializando payload de outbox: {0}")]
    Serializacion(#[from] serde_json::Error),
    #[error("Stock insuficiente en almacén origen para producto {producto_id}: disponible {disponible}, requerido {requerido}")]
    StockInsuficienteOrigen {
        producto_id: Uuid,
        disponible: Decimal,
        requerido: Decimal,
    },
}

// ============================================================================
// DTOs: ENVÍO DE TRASPASO (BORRADOR / NUEVO -> IN_TRANSIT)
// ============================================================================

#[derive(Debug, Clone, Deserialize)]
pub struct ItemEnvioTraspasoInput {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct CrearEnviarTraspasoRequest {
    pub folio: String,
    pub sucursal_origen_id: Uuid,
    pub sucursal_destino_id: Uuid,
    pub usuario_id: Uuid,
    pub items: Vec<ItemEnvioTraspasoInput>,
}

#[derive(Debug, Serialize)]
pub struct CrearEnviarTraspasoResponse {
    pub traspaso_id: Uuid,
    pub folio: String,
    pub folio_operacion_kardex: Uuid,
    pub estado: String,
    pub enviado_en: DateTime<Utc>,
    pub total_items: usize,
}

// ============================================================================
// DTOs: RECEPCIÓN EN RÁFAGA (IN_TRANSIT -> RECEIVED)
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct RecibirTraspasoRafagaRequest {
    pub sucursal_destino_id: Uuid,
    pub usuario_id: Uuid,
    /// Lista cruda de UIDs escaneados en ráfaga con pistola RFID/barcode/keyboard wedge.
    pub package_uids_escaneados: Vec<String>,
    /// Opcional: permite confirmar cantidades en ítems sin `package_uid` (por SKU/lote).
    pub recepciones_sin_uid: Option<Vec<RecepcionItemSinUidInput>>,
}

#[derive(Debug, Deserialize)]
pub struct RecepcionItemSinUidInput {
    pub traspaso_item_id: i64,
    pub cantidad_recibida: Decimal,
}

#[derive(Debug, Serialize)]
pub struct RecibirTraspasoRafagaResponse {
    pub traspaso_id: Uuid,
    pub folio: String,
    pub folio_operacion_kardex: Uuid,
    pub estado_final: String,
    pub recibido_en: Option<DateTime<Utc>>,
    pub total_lecturas_recibidas: usize,
    pub uids_unicos_procesados: usize,
    pub duplicados_en_rafaga: Vec<String>,
    pub uids_rechazados: Vec<String>,
    pub items_recibidos: usize,
}

// ============================================================================
// DTOs: VALIDACIÓN RÁPIDA DE RÁFAGA DE UIDs
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct ValidarRafagaUidsRequest {
    pub sucursal_id: Uuid,
    pub estados_permitidos: Option<Vec<String>>,
    pub package_uids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DetalleUidValidado {
    pub package_uid: String,
    pub valido: bool,
    pub motivo: Option<String>,
    pub producto_id: Option<Uuid>,
    pub estado_actual: Option<String>,
    pub cantidad_actual: Option<Decimal>,
}

#[derive(Debug, Serialize)]
pub struct ValidarRafagaUidsResponse {
    pub total_leidos: usize,
    pub total_unicos: usize,
    pub total_validos: usize,
    pub duplicados_en_rafaga: Vec<String>,
    pub resultados: Vec<DetalleUidValidado>,
}

#[derive(Debug, Serialize)]
struct EventoTraspasoOutbox<'a> {
    evento: &'static str,
    traspaso_id: Uuid,
    folio: &'a str,
    folio_operacion_kardex: Uuid,
    sucursal_origen_id: Uuid,
    sucursal_destino_id: Uuid,
    estado: &'a str,
}

// ============================================================================
// 1. CREAR Y DESPACHAR TRASPASO A `IN_TRANSIT`
// ============================================================================

pub async fn crear_y_enviar_traspaso(
    pool: &PgPool,
    req: CrearEnviarTraspasoRequest,
) -> Result<CrearEnviarTraspasoResponse, ErrorTraspasosSvc> {
    if req.sucursal_origen_id == req.sucursal_destino_id {
        return Err(ErrorTraspasosSvc::SucursalesIguales);
    }
    if req.items.is_empty() {
        return Err(ErrorTraspasosSvc::SinItemsTraspaso);
    } 

    let mut items_norm: Vec<(Uuid, Option<String>, Option<String>, Decimal)> =
        Vec::with_capacity(req.items.len());
    let mut uids_vistos: HashSet<String> = HashSet::new();

    for item in &req.items {
        if item.cantidad <= Decimal::ZERO {
            return Err(ErrorTraspasosSvc::CantidadInvalida);
        }
        let uid = normalizar_uid_opcional(item.package_uid.as_deref())?;
        if let Some(ref u) = uid {
            if !uids_vistos.insert(u.clone()) {
                return Err(ErrorTraspasosSvc::PackageUidInvalido(format!(
                    "{u} (duplicado en envío)"
                )));
            }
        }
        let lote = item
            .batch_number
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        items_norm.push((item.producto_id, uid, lote, item.cantidad));
    }

    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    validar_sucursal_activa(&mut tx, req.sucursal_origen_id).await?;
    validar_sucursal_activa(&mut tx, req.sucursal_destino_id).await?;
    
    let almacen_origen_id = resolver_almacen_sucursal(&mut tx, req.sucursal_origen_id).await?;

    let traspaso_id = Uuid::now_v7();
    let folio_kardex = Uuid::now_v7();
    let ahora = Utc::now();

    sqlx::query!(
        r#"
        INSERT INTO traspasos_sucursal (
            id, folio, sucursal_origen_id, sucursal_destino_id,
            estado, enviado_en, creado_por
        )
        VALUES ($1, $2, $3, $4, 'IN_TRANSIT', $5, $6)
        "#,
        traspaso_id,
        req.folio.trim(),
        req.sucursal_origen_id,
        req.sucursal_destino_id,
        ahora,
        req.usuario_id
    )
    .execute(&mut *tx)
    .await?;

    for (producto_id, uid_opt, lote_opt, cantidad) in &items_norm {
        sqlx::query!(
            r#"
            INSERT INTO traspaso_items (
                traspaso_id, producto_id, package_uid, batch_number,
                cantidad_enviada, cantidad_recibida, recibido_en_rafaga
            )
            VALUES ($1, $2, $3, $4, $5, 0, FALSE)
            "#,
            traspaso_id ,
            *producto_id,
            uid_opt.as_deref(),
            lote_opt.as_deref(),
            *cantidad
        )
        .execute(&mut *tx)
        .await?;

        let costo_mov = if let Some(uid) = uid_opt {
            let pkg = sqlx::query!(
                r#"
                SELECT producto_id,batch_number, sucursal_actual_id, estado, cantidad_actual, costo_unitario
                FROM paquetes_inventario
                WHERE package_uid = $1
                FOR UPDATE
                "#,
                uid
            )
            .fetch_optional(&mut *tx)
            .await?;

            let Some(pkg_row) = pkg else {
                return Err(ErrorTraspasosSvc::PaqueteNoDisponibleEnOrigen(uid.clone()));
            };

            if pkg_row.producto_id != *producto_id
                || pkg_row.sucursal_actual_id != Some(req.sucursal_origen_id)
                || pkg_row.estado != "DISPONIBLE"
                || pkg_row.cantidad_actual < *cantidad
            {
                return Err(ErrorTraspasosSvc::PaqueteNoDisponibleEnOrigen(uid.clone()));
            }

            let nueva_cant_pkg = pkg_row.cantidad_actual - *cantidad;
            let nuevo_estado_pkg = if nueva_cant_pkg == Decimal::ZERO {
                "EN_TRANSITO"
            } else {
                "DISPONIBLE"
            };

            sqlx::query!(
                r#"
                UPDATE paquetes_inventario
                SET cantidad_actual = $1,
                    estado = $2::text,
                    sucursal_actual_id = CASE
                        WHEN $2::text = 'EN_TRANSITO' THEN NULL
                        ELSE sucursal_actual_id
                    END,
                    actualizado_en = NOW()
                WHERE package_uid = $3
                "#,
                nueva_cant_pkg,
                nuevo_estado_pkg,
                uid
            )
            .execute(&mut *tx)
            .await?;

            pkg_row.costo_unitario
        } else {
            Decimal::ZERO
        };

        let (saldo_ant, costo_prom) = descontar_existencia_y_kardex(
            &mut tx,
            folio_kardex,
            almacen_origen_id,
            *producto_id,
            req.usuario_id,
            req.folio.trim(),
            *cantidad,
            costo_mov,
            uid_opt.as_deref(),
            lote_opt.as_deref(),
            "Salida por traspaso a sucursal destino (IN_TRANSIT)",
        )
        .await?;

        let _ = (saldo_ant, costo_prom);
    }

    let evento_payload = EventoTraspasoOutbox {
        evento: "inventario.traspaso.en_transito",
        traspaso_id,
        folio: req.folio.trim(),
        folio_operacion_kardex: folio_kardex,
        sucursal_origen_id: req.sucursal_origen_id,
        sucursal_destino_id: req.sucursal_destino_id,
        estado: "IN_TRANSIT",
    };

    sqlx::query!(
        r#"
        INSERT INTO outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
        VALUES ('inventario.traspaso.estado', $1, 'PENDIENTE', 0, NOW())
        "#,
        serde_json::to_value(&evento_payload)?
    )
    .execute(&mut *tx)
    .await?;

    let total_items = items_norm.len();
    tx.commit().await?;

    Ok(CrearEnviarTraspasoResponse {
        traspaso_id,
        folio: req.folio.trim().to_string(),
        folio_operacion_kardex: folio_kardex,
        estado: "IN_TRANSIT".to_string(),
        enviado_en: ahora,
        total_items,
    })
}

// ============================================================================
// 2. RECIBIR TRASPASO EN RÁFAGA (`IN_TRANSIT` -> `RECEIVED`)
// ============================================================================

pub async fn recibir_traspaso_en_rafaga(
    pool: &PgPool,
    traspaso_id: Uuid,
    req: RecibirTraspasoRafagaRequest,
) -> Result<RecibirTraspasoRafagaResponse, ErrorTraspasosSvc> {
    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;
    validar_sucursal_activa(&mut tx, req.sucursal_destino_id).await?;
    
    let almacen_destino_id = resolver_almacen_sucursal(&mut tx, req.sucursal_destino_id).await?;

    let traspaso = sqlx::query!(
        r#"
        SELECT id, folio, sucursal_origen_id, sucursal_destino_id, estado
        FROM traspasos_sucursal
        WHERE id = $1
        FOR UPDATE
        "#,
        traspaso_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(ErrorTraspasosSvc::TraspasoNoEncontrado(traspaso_id))?;

    if traspaso.estado != "IN_TRANSIT" {
        return Err(ErrorTraspasosSvc::EstadoTraspasoInvalido(
            traspaso_id,
            traspaso.estado,
            "IN_TRANSIT",
        ));
    }

    if traspaso.sucursal_destino_id != req.sucursal_destino_id {
        return Err(ErrorTraspasosSvc::SucursalDestinoIncorrecta(
            req.sucursal_destino_id,
            traspaso.sucursal_destino_id,
        ));
    }

    // Separar duplicados y validar formato de UIDs escaneados en ráfaga
    let total_lecturas_recibidas = req.package_uids_escaneados.len();
    let mut vistos: HashSet<String> = HashSet::new();
    let mut duplicados_en_rafaga: Vec<String> = Vec::new();
    let mut uids_unicos: Vec<String> = Vec::new();

    for raw_uid in &req.package_uids_escaneados {
        let uid = raw_uid.trim().to_uppercase();
        if uid.is_empty() || uid.len() > 24 {
            return Err(ErrorTraspasosSvc::PackageUidInvalido(uid));
        }
        if !vistos.insert(uid.clone()) {
            duplicados_en_rafaga.push(uid);
        } else {
            uids_unicos.push(uid);
        }
    }

    let items_db = sqlx::query!(
        r#"
        SELECT id, producto_id, package_uid, batch_number, cantidad_enviada, cantidad_recibida, recibido_en_rafaga
        FROM traspaso_items
        WHERE traspaso_id = $1
        ORDER BY id ASC
        FOR UPDATE
        "#,
        traspaso_id
    )
    .fetch_all(&mut *tx)
    .await?;

    let mut item_por_uid: HashMap<String, _> = HashMap::new();
    for item in &items_db {
        if let Some(ref u) = item.package_uid {
            item_por_uid.insert(u.trim().to_uppercase(), item);
        }
    }

    let mut uids_rechazados: Vec<String> = Vec::new();
    let mut items_recibidos_count: usize = 0;
    let folio_kardex = Uuid::now_v7();

    for uid in &uids_unicos {
        let Some(item_match) = item_por_uid.get(uid) else {
            uids_rechazados.push(uid.clone());
            continue;
        };

        let pkg_opt = sqlx::query!(
            r#"
            SELECT estado, cantidad_actual, costo_unitario
            FROM paquetes_inventario
            WHERE package_uid = $1
            FOR UPDATE
            "#,
            uid
        )
        .fetch_optional(&mut *tx)
        .await?;

        let Some(pkg) = pkg_opt else {
            uids_rechazados.push(uid.clone());
            continue;
        };

        if pkg.estado != "EN_TRANSITO" {
            return Err(ErrorTraspasosSvc::PaqueteNoCorrespondeATraspaso(uid.clone()));
        }

        let cant_recibir = item_match.cantidad_enviada;
        let nueva_cant_pkg = pkg.cantidad_actual + cant_recibir;

        sqlx::query!(
            r#"
            UPDATE paquetes_inventario
            SET sucursal_actual_id = $1,
                estado = 'DISPONIBLE',
                cantidad_actual = $2,
                actualizado_en = NOW()
            WHERE package_uid = $3
            "#,
            req.sucursal_destino_id,
            nueva_cant_pkg,
            uid
        )
        .execute(&mut *tx)
        .await?;

        sqlx::query!(
            r#"
            UPDATE traspaso_items
            SET cantidad_recibida = $1,
                recibido_en_rafaga = TRUE
            WHERE id = $2
            "#,
            cant_recibir,
            item_match.id
        )
        .execute(&mut *tx)
        .await?;

        ingresar_existencia_y_kardex(
            &mut tx,
            folio_kardex,
            almacen_destino_id,
            item_match.producto_id,
            req.usuario_id,
            &traspaso.folio,
            cant_recibir,
            pkg.costo_unitario,
            Some(uid.as_str()),
            item_match.batch_number.as_deref(),
            "Entrada por recepción de traspaso en ráfaga (RECEIVED)",
        )
        .await?;

        items_recibidos_count += 1;
    }

    // Procesar recepciones explícitas de ítems sin `package_uid` (si aplica)
    if let Some(recepciones_sku) = req.recepciones_sin_uid {
        for rec in recepciones_sku {
            if rec.cantidad_recibida <= Decimal::ZERO {
                return Err(ErrorTraspasosSvc::CantidadInvalida);
            }
            let Some(item_row) = items_db.iter().find(|it| it.id == rec.traspaso_item_id) else {
                continue;
            };
            if item_row.package_uid.is_some() {
                continue;
            }

            sqlx::query!(
                r#"
                UPDATE traspaso_items
                SET cantidad_recibida = $1
                WHERE id = $2
                "#,
                rec.cantidad_recibida,
                item_row.id
            )
            .execute(&mut *tx)
            .await?;

            ingresar_existencia_y_kardex(
                &mut tx,
                folio_kardex,
                almacen_destino_id,
                item_row.producto_id,
                req.usuario_id,
                &traspaso.folio,
                rec.cantidad_recibida,
                Decimal::ZERO,
                None,
                item_row.batch_number.as_deref(),
                "Entrada por recepción de traspaso por SKU",
            )
            .await?;

            items_recibidos_count += 1;
        }
    }

    // Verificar si todos los ítems del traspaso quedaron completamente recibidos
    let pendientes: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*)
        FROM traspaso_items
        WHERE traspaso_id = $1
          AND cantidad_recibida < cantidad_enviada
        "#,
        traspaso_id
    )
    .fetch_one(&mut *tx)
    .await?
    .unwrap_or(0);

    let (estado_final, recibido_en) = if pendientes == 0 {
        let fecha_rec = Utc::now();
        sqlx::query!(
            r#"
            UPDATE traspasos_sucursal
            SET estado = 'RECEIVED',
                recibido_en = $1
            WHERE id = $2
            "#,
            fecha_rec,
            traspaso_id
        )
        .execute(&mut *tx)
        .await?;
        ("RECEIVED".to_string(), Some(fecha_rec))
    } else {
        ("IN_TRANSIT".to_string(), None)
    };

    let evento_payload = EventoTraspasoOutbox {
        evento: if estado_final == "RECEIVED" {
            "inventario.traspaso.recibido_completo"
        } else {
            "inventario.traspaso.recepcion_parcial"
        },
        traspaso_id,
        folio: &traspaso.folio,
        folio_operacion_kardex: folio_kardex,
        sucursal_origen_id: traspaso.sucursal_origen_id,
        sucursal_destino_id: traspaso.sucursal_destino_id,
        estado: &estado_final,
    };

    sqlx::query!(
        r#"
        INSERT INTO outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
        VALUES ('inventario.traspaso.estado', $1, 'PENDIENTE', 0, NOW())
        "#,
        serde_json::to_value(&evento_payload)?
    )
    .execute(&mut *tx)
    .await?;

    let uids_unicos_procesados = uids_unicos.len();
    tx.commit().await?;

    Ok(RecibirTraspasoRafagaResponse {
        traspaso_id,
        folio: traspaso.folio,
        folio_operacion_kardex: folio_kardex,
        estado_final,
        recibido_en,
        total_lecturas_recibidas,
        uids_unicos_procesados,
        duplicados_en_rafaga,
        uids_rechazados,
        items_recibidos: items_recibidos_count,
    })
}

// ============================================================================
// 3. VALIDACIÓN EN RÁFAGA DE PACKAGE_UIDs (RFID / BARCODE / KEYBOARD WEDGE)
// ============================================================================

pub async fn validar_rafaga_uids(
    pool: &PgPool,
    req: ValidarRafagaUidsRequest,
) -> Result<ValidarRafagaUidsResponse, ErrorTraspasosSvc> {
    let total_leidos = req.package_uids.len();
    let mut vistos: HashSet<String> = HashSet::new();
    let mut duplicados_en_rafaga: Vec<String> = Vec::new();
    let mut uids_unicos: Vec<String> = Vec::new();

    for raw in &req.package_uids {
        let uid = raw.trim().to_uppercase();
        if uid.is_empty() || uid.len() > 24 {
            return Err(ErrorTraspasosSvc::PackageUidInvalido(uid));
        }
        if !vistos.insert(uid.clone()) {
            duplicados_en_rafaga.push(uid);
        } else {
            uids_unicos.push(uid);
        }
    }

    let estados_set: Option<HashSet<String>> = req.estados_permitidos.map(|vec| {
        vec.into_iter()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect()
    });

    let mut resultados: Vec<DetalleUidValidado> = Vec::with_capacity(uids_unicos.len());
    let mut total_validos = 0usize;

    for uid in &uids_unicos {
        let row = sqlx::query!(
            r#"
            SELECT producto_id, sucursal_actual_id, estado, cantidad_actual
            FROM paquetes_inventario
            WHERE package_uid = $1
            "#,
            uid
        )
        .fetch_optional(pool)
        .await?;

        match row {
            None => resultados.push(DetalleUidValidado {
                package_uid: uid.clone(),
                valido: false,
                motivo: Some("No registrado en paquetes_inventario".to_string()),
                producto_id: None,
                estado_actual: None,
                cantidad_actual: None,
            }),
            Some(p) => {
                let estado_ok = match &estados_set {
                    Some(permitidos) if !permitidos.is_empty() => permitidos.contains(&p.estado),
                    _ => p.estado == "DISPONIBLE",
                };
                let sucursal_ok = p.sucursal_actual_id == Some(req.sucursal_id);

                if estado_ok && sucursal_ok {
                    total_validos += 1;
                    resultados.push(DetalleUidValidado {
                        package_uid: uid.clone(),
                        valido: true,
                        motivo: None,
                        producto_id: Some(p.producto_id),
                        estado_actual: Some(p.estado),
                        cantidad_actual: Some(p.cantidad_actual),
                    });
                } else {
                    let motivo = if !sucursal_ok && !estado_ok {
                        format!(
                            "Sucursal distinta a {} y estado '{}'",
                            req.sucursal_id, p.estado
                        )
                    } else if !sucursal_ok {
                        format!("Asignado a otra sucursal ({:?})", p.sucursal_actual_id)
                    } else {
                        format!("Estado '{}' no permitido", p.estado)
                    };

                    resultados.push(DetalleUidValidado {
                        package_uid: uid.clone(),
                        valido: false,
                        motivo: Some(motivo),
                        producto_id: Some(p.producto_id),
                        estado_actual: Some(p.estado),
                        cantidad_actual: Some(p.cantidad_actual),
                    });
                }
            }
        }
    }

    Ok(ValidarRafagaUidsResponse {
        total_leidos,
        total_unicos: uids_unicos.len(),
        total_validos,
        duplicados_en_rafaga,
        resultados,
    })
}

// ============================================================================
// HELPERS INTERNOS DE KARDEX Y EXISTENCIAS
// ============================================================================

async fn validar_sucursal_activa(
    tx: &mut Transaction<'_, Postgres>,
    sucursal_id: Uuid,
) -> Result<(), ErrorTraspasosSvc> {
    let activa: Option<bool> =
        sqlx::query_scalar!("SELECT activa FROM sucursales WHERE id = $1", sucursal_id)
            .fetch_optional(&mut **tx)
            .await?;

    if activa != Some(true) {
        return Err(ErrorTraspasosSvc::SucursalNoValida(sucursal_id));
    }
    Ok(())
}

async fn resolver_almacen_sucursal(
    tx: &mut Transaction<'_, Postgres>,
    sucursal_id: Uuid,
) -> Result<Uuid, ErrorTraspasosSvc> {
    sqlx::query_scalar!(
        r#"
        SELECT id
        FROM almacenes
        WHERE activo = TRUE
          AND (sucursal_id = $1 OR ($1 = '11111111-1111-1111-1111-111111111111' AND id = $1))
        ORDER BY CASE WHEN tipo = 'GENERAL' THEN 0 ELSE 1 END, creado_en ASC
        LIMIT 1
        "#,
        sucursal_id
    )
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(ErrorTraspasosSvc::AlmacenNoEncontrado(sucursal_id))
}

fn normalizar_uid_opcional(raw: Option<&str>) -> Result<Option<String>, ErrorTraspasosSvc> {
    let Some(s) = raw else {
        return Ok(None);
    };
    let norm = s.trim().to_uppercase();
    if norm.is_empty() {
        return Ok(None);
    }
    if norm.len() > 24 {
        return Err(ErrorTraspasosSvc::PackageUidInvalido(norm));
    }
    Ok(Some(norm))
}

#[allow(clippy::too_many_arguments)]
async fn descontar_existencia_y_kardex(
    tx: &mut Transaction<'_, Postgres>,
    folio_operacion: Uuid,
    almacen_id: Uuid,
    producto_id: Uuid,
    usuario_id: Uuid,
    referencia_documento: &str,
    cantidad: Decimal,
    costo_unitario: Decimal,
    package_uid: Option<&str>,
    batch_number: Option<&str>,
    notas: &str,
) -> Result<(Decimal, Decimal), ErrorTraspasosSvc> {
    let actual = sqlx::query!(
        r#"
        SELECT cantidad_disponible, costo_promedio_ponderado
        FROM existencias_actuales
        WHERE almacen_id = $1 AND producto_id = $2
        FOR UPDATE
        "#,
        almacen_id,
        producto_id
    )
    .fetch_optional(&mut **tx)
    .await?;

    let (saldo_anterior, costo_promedio_actual) = match actual {
        Some(r) => (r.cantidad_disponible, r.costo_promedio_ponderado),
        None => (Decimal::ZERO, Decimal::ZERO),
    };

    if saldo_anterior < cantidad {
        return Err(ErrorTraspasosSvc::StockInsuficienteOrigen {
            producto_id,
            disponible: saldo_anterior,
            requerido: cantidad,
        });
    }

    let saldo_nuevo = saldo_anterior - cantidad;

    let costo_unit_efectivo = if costo_unitario > Decimal::ZERO {
        costo_unitario
    } else {
        costo_promedio_actual
    };

    sqlx::query!(
        r#"
        INSERT INTO existencias_actuales (almacen_id, producto_id, cantidad_disponible, costo_promedio_ponderado)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (almacen_id, producto_id)
        DO UPDATE SET cantidad_disponible = EXCLUDED.cantidad_disponible
        "#,
        almacen_id,
        producto_id,
        saldo_nuevo,
        costo_promedio_actual
    )
    .execute(&mut **tx)
    .await?;

    sqlx::query!(
        r#"
        INSERT INTO kardex_movimientos (
            folio_operacion, almacen_id, producto_id, usuario_id,
            tipo, referencia_documento, cantidad,
            saldo_anterior, saldo_nuevo,
            costo_unitario, costo_promedio_resultante,
            notas, package_uid, batch_number
        )
        VALUES (
            $1, $2, $3, $4,
            'TRASPASO_SALIDA'::public.tipo_movimiento_kardex,
            $5, $6, $7, $8, $9, $10, $11, $12, $13
        )
        "#,
        folio_operacion,
        almacen_id,
        producto_id,
        usuario_id,
        referencia_documento,
        cantidad,
        saldo_anterior,
        saldo_nuevo,
        costo_unit_efectivo,
        costo_promedio_actual,
        notas,
        package_uid,
        batch_number
    )
    .execute(&mut **tx)
    .await?;

    Ok((saldo_anterior, costo_promedio_actual))
}

#[allow(clippy::too_many_arguments)]
async fn ingresar_existencia_y_kardex(
    tx: &mut Transaction<'_, Postgres>,
    folio_operacion: Uuid,
    almacen_id: Uuid,
    producto_id: Uuid,
    usuario_id: Uuid,
    referencia_documento: &str,
    cantidad: Decimal,
    costo_unitario: Decimal,
    package_uid: Option<&str>,
    batch_number: Option<&str>,
    notas: &str,
) -> Result<(Decimal, Decimal), ErrorTraspasosSvc> {
    let actual = sqlx::query!(
        r#"
        SELECT cantidad_disponible, costo_promedio_ponderado
        FROM existencias_actuales
        WHERE almacen_id = $1 AND producto_id = $2
        FOR UPDATE
        "#,
        almacen_id,
        producto_id
    )
    .fetch_optional(&mut **tx)
    .await?;

    let (saldo_anterior, costo_promedio_anterior) = match actual {
        Some(r) => (r.cantidad_disponible, r.costo_promedio_ponderado),
        None => (Decimal::ZERO, Decimal::ZERO),
    };

    let saldo_nuevo = saldo_anterior + cantidad;
    let costo_entrada = if costo_unitario > Decimal::ZERO {
        costo_unitario
    } else {
        costo_promedio_anterior
    };

    let costo_promedio_nuevo = if saldo_nuevo > Decimal::ZERO {
        let valor_anterior = saldo_anterior.max(Decimal::ZERO) * costo_promedio_anterior;
        let valor_entrada = cantidad * costo_entrada;
        (valor_anterior + valor_entrada) / saldo_nuevo
    } else {
        costo_entrada
    };

    sqlx::query!(
        r#"
        INSERT INTO existencias_actuales (almacen_id, producto_id, cantidad_disponible, costo_promedio_ponderado)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (almacen_id, producto_id)
        DO UPDATE SET
            cantidad_disponible = EXCLUDED.cantidad_disponible,
            costo_promedio_ponderado = EXCLUDED.costo_promedio_ponderado
        "#,
        almacen_id,
        producto_id,
        saldo_nuevo,
        costo_promedio_nuevo
    )
    .execute(&mut **tx)
    .await?;

    sqlx::query!(
        r#"
        INSERT INTO kardex_movimientos (
            folio_operacion, almacen_id, producto_id, usuario_id,
            tipo, referencia_documento, cantidad,
            saldo_anterior, saldo_nuevo,
            costo_unitario, costo_promedio_resultante,
            notas, package_uid, batch_number
        )
        VALUES (
            $1, $2, $3, $4,
            'TRASPASO_ENTRADA'::public.tipo_movimiento_kardex,
            $5, $6, $7, $8, $9, $10, $11, $12, $13
        )
        "#,
        folio_operacion,
        almacen_id,
        producto_id,
        usuario_id,
        referencia_documento,
        cantidad,
        saldo_anterior,
        saldo_nuevo,
        costo_entrada,
        costo_promedio_nuevo,
        notas,
        package_uid,
        batch_number
    )
    .execute(&mut **tx)
    .await?;

    Ok((saldo_anterior, costo_promedio_nuevo))
}

// ============================================================================
// DTOs Y SERVICIOS: CONSULTA Y CANCELACIÓN DE TRASPASOS MULTI-SUCURSAL
// ============================================================================

#[derive(Debug, Deserialize)]
pub struct ListarTraspasosQuery {
    pub sucursal_origen_id: Option<Uuid>,
    pub sucursal_destino_id: Option<Uuid>,
    pub estado: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TraspasoResumenDto {
    pub id: Uuid,
    pub folio: String,
    pub sucursal_origen_id: Uuid,
    pub sucursal_destino_id: Uuid,
    pub estado: String,
    pub enviado_en: Option<DateTime<Utc>>,
    pub recibido_en: Option<DateTime<Utc>>,
    pub creado_por: Uuid,
    pub creado_en: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct TraspasoItemDetalleDto {
    pub id: i64,
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad_enviada: Decimal,
    pub cantidad_recibida: Decimal,
    pub pendiente_recibir: Decimal,
    pub recibido_en_rafaga: bool,
}

#[derive(Debug, Serialize)]
pub struct TraspasoDetalleResponse {
    pub traspaso: TraspasoResumenDto,
    pub items: Vec<TraspasoItemDetalleDto>,
}

#[derive(Debug, Deserialize)]
pub struct CancelarTraspasoRequest {
    pub usuario_id: Uuid,
    pub motivo: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CancelarTraspasoResponse {
    pub traspaso_id: Uuid,
    pub folio: String,
    pub folio_operacion_kardex: Uuid,
    pub estado_final: String,
    pub items_revertidos: usize,
}

pub async fn listar_traspasos(
    pool: &PgPool,
    filtro: ListarTraspasosQuery,
) -> Result<Vec<TraspasoResumenDto>, ErrorTraspasosSvc> {
    let estado_norm = filtro
        .estado
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_uppercase);

    let rows = sqlx::query!(
        r#"
        SELECT
            id,
            folio,
            sucursal_origen_id,
            sucursal_destino_id,
            estado,
            enviado_en,
            recibido_en,
            creado_por,
            creado_en
        FROM public.traspasos_sucursal
        WHERE ($1::uuid IS NULL OR sucursal_origen_id = $1)
          AND ($2::uuid IS NULL OR sucursal_destino_id = $2)
          AND ($3::text IS NULL OR estado = $3)
        ORDER BY creado_en DESC
        LIMIT 100
        "#,
        filtro.sucursal_origen_id,
        filtro.sucursal_destino_id,
        estado_norm
    )
    .fetch_all(pool)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| TraspasoResumenDto {
            id: r.id,
            folio: r.folio,
            sucursal_origen_id: r.sucursal_origen_id,
            sucursal_destino_id: r.sucursal_destino_id,
            estado: r.estado,
            enviado_en: r.enviado_en,
            recibido_en: r.recibido_en,
            creado_por: r.creado_por,
            creado_en: r.creado_en,
        })
        .collect())
}

pub async fn obtener_detalle_traspaso(
    pool: &PgPool,
    traspaso_id: Uuid,
) -> Result<TraspasoDetalleResponse, ErrorTraspasosSvc> {
    let cab = sqlx::query!(
        r#"
        SELECT
            id,
            folio,
            sucursal_origen_id,
            sucursal_destino_id,
            estado,
            enviado_en,
            recibido_en,
            creado_por,
            creado_en
        FROM public.traspasos_sucursal
        WHERE id = $1
        "#,
        traspaso_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or(ErrorTraspasosSvc::TraspasoNoEncontrado(traspaso_id))?;

    let items_db = sqlx::query!(
        r#"
        SELECT
            id,
            producto_id,
            package_uid,
            batch_number,
            cantidad_enviada,
            cantidad_recibida,
            recibido_en_rafaga
        FROM public.traspaso_items
        WHERE traspaso_id = $1
        ORDER BY id ASC
        "#,
        traspaso_id
    )
    .fetch_all(pool)
    .await?;

    let items = items_db
        .into_iter()
        .map(|it| TraspasoItemDetalleDto {
            id: it.id,
            producto_id: it.producto_id,
            package_uid: it.package_uid,
            batch_number: it.batch_number,
            cantidad_enviada: it.cantidad_enviada,
            cantidad_recibida: it.cantidad_recibida,
            pendiente_recibir: (it.cantidad_enviada - it.cantidad_recibida).max(Decimal::ZERO),
            recibido_en_rafaga: it.recibido_en_rafaga,
        })
        .collect();

    Ok(TraspasoDetalleResponse {
        traspaso: TraspasoResumenDto {
            id: cab.id,
            folio: cab.folio,
            sucursal_origen_id: cab.sucursal_origen_id,
            sucursal_destino_id: cab.sucursal_destino_id,
            estado: cab.estado,
            enviado_en: cab.enviado_en,
            recibido_en: cab.recibido_en,
            creado_por: cab.creado_por,
            creado_en: cab.creado_en,
        },
        items,
    })
}

pub async fn cancelar_traspaso_en_transito(
    pool: &PgPool,
    traspaso_id: Uuid,
    req: CancelarTraspasoRequest,
) -> Result<CancelarTraspasoResponse, ErrorTraspasosSvc> {
    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    let traspaso = sqlx::query!(
        r#"
        SELECT id, folio, sucursal_origen_id, sucursal_destino_id, estado
        FROM public.traspasos_sucursal
        WHERE id = $1
        FOR UPDATE
        "#,
        traspaso_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(ErrorTraspasosSvc::TraspasoNoEncontrado(traspaso_id))?;

    if traspaso.estado != "IN_TRANSIT" {
        return Err(ErrorTraspasosSvc::EstadoTraspasoInvalido(
            traspaso_id,
            traspaso.estado,
            "IN_TRANSIT",
        ));
    }

    let almacen_origen_id = resolver_almacen_sucursal(&mut tx, traspaso.sucursal_origen_id).await?;

    let items = sqlx::query!(
        r#"
        SELECT id, producto_id, package_uid, batch_number, cantidad_enviada, cantidad_recibida
        FROM public.traspaso_items
        WHERE traspaso_id = $1
        ORDER BY id ASC
        FOR UPDATE
        "#,
        traspaso_id
    )
    .fetch_all(&mut *tx)
    .await?;

    let folio_kardex = Uuid::now_v7();
    let nota_cancelacion = req
        .motivo
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Reingreso por cancelación de traspaso en tránsito");

    let mut items_revertidos = 0usize;

    for it in items {
        let pendiente = it.cantidad_enviada - it.cantidad_recibida;
        if pendiente <= Decimal::ZERO {
            continue;
        }

        let costo_rev = if let Some(ref uid) = it.package_uid {
            let pkg = sqlx::query!(
                r#"
                SELECT cantidad_actual, costo_unitario
                FROM public.paquetes_inventario
                WHERE package_uid = $1
                FOR UPDATE
                "#,
                uid
            )
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| ErrorTraspasosSvc::PaqueteNoCorrespondeATraspaso(uid.clone()))?;

            sqlx::query!(
                r#"
                UPDATE public.paquetes_inventario
                SET sucursal_actual_id = $1,
                    estado = 'DISPONIBLE',
                    cantidad_actual = cantidad_actual + $2,
                    actualizado_en = NOW()
                WHERE package_uid = $3
                "#,
                traspaso.sucursal_origen_id,
                pendiente,
                uid
            )
            .execute(&mut *tx)
            .await?;

            pkg.costo_unitario
        } else {
            Decimal::ZERO
        };

        ingresar_existencia_y_kardex(
            &mut tx,
            folio_kardex,
            almacen_origen_id,
            it.producto_id,
            req.usuario_id,
            &traspaso.folio,
            pendiente,
            costo_rev,
            it.package_uid.as_deref(),
            it.batch_number.as_deref(),
            nota_cancelacion,
        )
        .await?;

        items_revertidos += 1;
    }

    sqlx::query!(
        r#"
        UPDATE public.traspasos_sucursal
        SET estado = 'CANCELADO'
        WHERE id = $1
        "#,
        traspaso_id
    )
    .execute(&mut *tx)
    .await?;

    let evento_payload = EventoTraspasoOutbox {
        evento: "inventario.traspaso.cancelado",
        traspaso_id,
        folio: &traspaso.folio,
        folio_operacion_kardex: folio_kardex,
        sucursal_origen_id: traspaso.sucursal_origen_id,
        sucursal_destino_id: traspaso.sucursal_destino_id,
        estado: "CANCELADO",
    };

    sqlx::query!(
        r#"
        INSERT INTO public.outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
        VALUES ('inventario.traspaso.estado', $1, 'PENDIENTE', 0, NOW())
        "#,
        serde_json::to_value(&evento_payload)?
    )
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(CancelarTraspasoResponse {
        traspaso_id,
        folio: traspaso.folio,
        folio_operacion_kardex: folio_kardex,
        estado_final: "CANCELADO".to_string(),
        items_revertidos,
    })
}
