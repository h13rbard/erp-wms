use std::collections::HashMap;
use chrono::Utc;
use rust_decimal::Decimal;
use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::domain::conteos::{
    LecturaRafagaItem, LineaResultadoConteo, ProcesarConteoRafagaRequest,
    ProcesarConteoRafagaResponse,AprobarConteoRequest,AprobarConteoResponse,
};

#[derive(Debug, thiserror::Error)]
pub enum ConteoError {
    #[error("La ráfaga debe contener al menos una lectura válida")]
    RafagaVacia,
    #[error("Cantidad física negativa no permitida para producto {0}")]
    CantidadNegativa(Uuid),
    #[error("Se requiere aprobado_por_id para aplicar ajustes al Kardex")]
    AprobadorRequerido,
    #[error("El almacén {0} no existe, está inactivo o no pertenece a la sucursal indicada")]
    AlmacenInvalido(Uuid),
    #[error("El paquete UID {0} no existe en paquetes_inventario o pertenece a otro producto")]
    PaqueteInvalido(String),
    #[error("Error de base de datos: {0}")]
    Database(#[from] sqlx::Error),
    #[error("La conciliación {0} no existe o no corresponde a un conteo cíclico en ráfaga")]
    ConteoNoEncontrado(Uuid),
    #[error("La conciliación {0} ya se encuentra en estado CONCILIADA")]
    ConteoYaConciliado(Uuid),
    #[error("No existen líneas con discrepancia pendiente para aprobar en la conciliación {0}")]
    SinLineasPendientes(Uuid),
}

struct SaldoBloqueado {
    cantidad_actual: Decimal,
    costo_unitario: Decimal,
    batch_number: Option<String>,
    expiration_date: Option<chrono::NaiveDate>,
}

pub struct ConteoRafagaService;

impl ConteoRafagaService {
    pub async fn procesar_rafaga(
        pool: &PgPool,
        req: ProcesarConteoRafagaRequest,
    ) -> Result<ProcesarConteoRafagaResponse, ConteoError> {
        if req.lecturas.is_empty() {
            return Err(ConteoError::RafagaVacia);
        }

        if req.aplicar_ajustes_aprobados && req.aprobado_por_id.is_none() {
            return Err(ConteoError::AprobadorRequerido);
        }

        for item in &req.lecturas {
            if item.cantidad_fisica < Decimal::ZERO {
                return Err(ConteoError::CantidadNegativa(item.producto_id));
            }
        }

        let lecturas_consolidadas = Self::consolidar_lecturas(req.lecturas);
        let umbral_alerta = req.umbral_alerta_diferencia.unwrap_or(Decimal::ZERO);

        let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

        let almacen_valido: Option<bool> = sqlx::query_scalar!(
            r#"
            SELECT activo
            FROM public.almacenes
            WHERE id = $1
              AND activo = true
              AND (sucursal_id = $2 OR sucursal_id IS NULL)
            "#,
            req.almacen_id,
            req.sucursal_id
        )
        .fetch_optional(&mut *tx)
        .await?;

        if almacen_valido.is_none() {
            return Err(ConteoError::AlmacenInvalido(req.almacen_id));
        }

        let ahora = Utc::now();
        let fecha_corte = req.fecha_corte.unwrap_or_else(|| ahora.date_naive());
        let folio_operacion = Uuid::now_v7();
        let referencia_doc = format!("RAFAGA-{}", fecha_corte.format("%Y%m%d"));

        let conciliacion_id: Uuid = sqlx::query_scalar!(
            r#"
            INSERT INTO public.conciliaciones_tres_vias (
                sucursal_id,
                fecha_corte,
                origen_externo,
                estado,
                generado_por
            )
            VALUES ($1, $2, 'CONTEO_CICLICO_RAFAGA', 'ABIERTA', $3)
            ON CONFLICT (sucursal_id, fecha_corte, origen_externo)
            DO UPDATE SET
                generado_por = EXCLUDED.generado_por,
                estado = 'ABIERTA'
            RETURNING id
            "#,
            req.sucursal_id,
            fecha_corte,
            req.usuario_id
        )
        .fetch_one(&mut *tx)
        .await?;

        let mut resultados = Vec::with_capacity(lecturas_consolidadas.len());
        let mut lineas_con_diferencia = 0usize;
        let mut ajustes_aplicados = 0usize;
        let mut alertas_outbox_emitidas = 0usize;

        for lectura in lecturas_consolidadas {
            let saldo = Self::obtener_y_bloquear_saldo(
                &mut tx,
                req.almacen_id,
                lectura.producto_id,
                lectura.package_uid.as_deref(),
            )
            .await?;

            let diff_fisico_vs_teorico = lectura.cantidad_fisica - saldo.cantidad_actual;
            let inv_externo = lectura.inventario_externo.unwrap_or(saldo.cantidad_actual);
            let diff_externo_vs_teorico = inv_externo - saldo.cantidad_actual;
            let diff_fisico_vs_externo = lectura.cantidad_fisica - inv_externo;
            let tiene_discrepancia = diff_fisico_vs_teorico != Decimal::ZERO;

            if tiene_discrepancia {
                lineas_con_diferencia += 1;
            }

            let batch_final = lectura.batch_number.clone().or(saldo.batch_number.clone());
            let mut kardex_mov_id: Option<i64> = None;
            let mut ajuste_aplicado = false;

            if req.aplicar_ajustes_aprobados && tiene_discrepancia {
                let cantidad_abs = diff_fisico_vs_teorico.abs();
                let tipo_kardex = if diff_fisico_vs_teorico > Decimal::ZERO {
                    "AJUSTE_POSITIVO"
                } else {
                    "AJUSTE_NEGATIVO"
                };

                let (saldo_alm_anterior, saldo_alm_nuevo, cpp_actual) =
                    Self::aplicar_delta_existencia_almacen(
                        &mut tx,
                        req.almacen_id,
                        lectura.producto_id,
                        diff_fisico_vs_teorico,
                        saldo.costo_unitario,
                    )
                    .await?;

                if let Some(ref uid) = lectura.package_uid {
                    let nuevo_estado_pkg = if lectura.cantidad_fisica == Decimal::ZERO {
                        "MERMA"
                    } else {
                        "DISPONIBLE"
                    };

                    sqlx::query!(
                        r#"
                        UPDATE public.paquetes_inventario
                        SET cantidad_actual = $2,
                            sucursal_actual_id = $3,
                            estado = $4,
                            actualizado_en = NOW()
                        WHERE package_uid = $1
                        "#,
                        uid,
                        lectura.cantidad_fisica,
                        req.sucursal_id,
                        nuevo_estado_pkg
                    )
                    .execute(&mut *tx)
                    .await?;
                }

                let mov_id: i64 = sqlx::query_scalar!(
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
                        $5::public.tipo_movimiento_kardex,
                        $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
                    )
                    RETURNING id
                    "#,
                    folio_operacion,
                    req.almacen_id,
                    lectura.producto_id,
                    req.aprobado_por_id.unwrap_or(req.usuario_id),
                    tipo_kardex as _,
                    referencia_doc,
                    cantidad_abs,
                    saldo_alm_anterior,
                    saldo_alm_nuevo,
                    cpp_actual,
                    cpp_actual,
                    lectura.notas.clone().or_else(|| req.motivo_general.clone()),
                    lectura.package_uid,
                    batch_final,
                    saldo.expiration_date
                )
                .fetch_one(&mut *tx)
                .await?;

                kardex_mov_id = Some(mov_id);
                ajuste_aplicado = true;
                ajustes_aplicados += 1;
            }

            let detalle_texto = if tiene_discrepancia {
                Some(format!(
                    "Teórico: {}, Físico: {}, Diff: {} (Ajuste aplicado: {})",
                    saldo.cantidad_actual, lectura.cantidad_fisica, diff_fisico_vs_teorico, ajuste_aplicado
                ))
            } else {
                lectura.notas.clone()
            };

            let linea_id: i64 = sqlx::query_scalar!(
                r#"
                INSERT INTO public.conciliacion_tres_vias_lineas (
                    conciliacion_id,
                    producto_id,
                    package_uid,
                    batch_number,
                    stock_teorico_kardex,
                    conteo_fisico,
                    inventario_externo,
                    diff_fisico_vs_teorico,
                    diff_externo_vs_teorico,
                    diff_fisico_vs_externo,
                    tiene_discrepancia,
                    detalle_discrepancia
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                RETURNING id
                "#,
                conciliacion_id,
                lectura.producto_id,
                lectura.package_uid,
                batch_final,
                saldo.cantidad_actual,
                lectura.cantidad_fisica,
                inv_externo,
                diff_fisico_vs_teorico,
                diff_externo_vs_teorico,
                diff_fisico_vs_externo,
                tiene_discrepancia,
                detalle_texto
            )
            .fetch_one(&mut *tx)
            .await?;

            let mut alerta_generada = false;
            if diff_fisico_vs_teorico.abs() > umbral_alerta {
                let payload = json!({
                    "conciliacion_id": conciliacion_id,
                    "linea_id": linea_id,
                    "folio_operacion": folio_operacion,
                    "sucursal_id": req.sucursal_id,
                    "almacen_id": req.almacen_id,
                    "producto_id": lectura.producto_id,
                    "package_uid": lectura.package_uid,
                    "batch_number": batch_final,
                    "stock_teorico_kardex": saldo.cantidad_actual.to_string(),
                    "conteo_fisico": lectura.cantidad_fisica.to_string(),
                    "diferencia_kardex_fisico": diff_fisico_vs_teorico.to_string(),
                    "ajuste_aplicado": ajuste_aplicado,
                    "kardex_movimiento_id": kardex_mov_id,
                    "aprobado_por_id": req.aprobado_por_id,
                    "origen": "conteo_ciclico_rafaga"
                });

                sqlx::query!(
                    r#"
                    INSERT INTO public.outbox_eventos (
                        topico,
                        payload,
                        estado,
                        intentos,
                        siguiente_intento_en
                    )
                    VALUES ('inventario.conciliacion.alerta', $1, 'PENDIENTE'::public.estado_outbox, 0, NOW())
                    "#,
                    payload
                )
                .execute(&mut *tx)
                .await?;

                alerta_generada = true;
                alertas_outbox_emitidas += 1;
            }

            resultados.push(LineaResultadoConteo {
                linea_id,
                producto_id: lectura.producto_id,
                package_uid: lectura.package_uid,
                batch_number: batch_final,
                stock_teorico_kardex: saldo.cantidad_actual,
                conteo_fisico: lectura.cantidad_fisica,
                diff_fisico_vs_teorico,
                ajuste_aplicado,
                kardex_movimiento_id: kardex_mov_id,
                alerta_generada,
            });
        }

        let estado_final = if lineas_con_diferencia == 0 || ajustes_aplicados == lineas_con_diferencia {
            "CONCILIADA"
        } else {
            "CON_DIFERENCIAS"
        };

        sqlx::query!(
            r#"
            UPDATE public.conciliaciones_tres_vias
            SET estado = $2
            WHERE id = $1
            "#,
            conciliacion_id,
            estado_final
        )
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(ProcesarConteoRafagaResponse {
            conciliacion_id,
            folio_operacion,
            sucursal_id: req.sucursal_id,
            almacen_id: req.almacen_id,
            estado: estado_final.to_string(),
            total_lineas: resultados.len(),
            lineas_con_diferencia,
            ajustes_aplicados,
            alertas_outbox_emitidas,
            procesado_en: ahora,
            detalles: resultados,
        })
    }

    // 2) Agrega este método dentro de `impl ConteoRafagaService`:
    pub async fn aprobar_conteo(
        pool: &PgPool,
        conciliacion_id: Uuid,
        req: AprobarConteoRequest,
    ) -> Result<AprobarConteoResponse, ConteoError> {
        let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

        // 1. Bloquear cabecera de conciliaciones_tres_vias
        let cabecera = sqlx::query!(
            r#"
            SELECT sucursal_id, fecha_corte, origen_externo, estado
            FROM public.conciliaciones_tres_vias
            WHERE id = $1
            FOR UPDATE
            "#,
            conciliacion_id
        )
        .fetch_optional(&mut *tx)
        .await?;

        let Some(cab) = cabecera else {
            return Err(ConteoError::ConteoNoEncontrado(conciliacion_id));
        };

        if cab.origen_externo != "CONTEO_CICLICO_RAFAGA" {
            return Err(ConteoError::ConteoNoEncontrado(conciliacion_id));
        }

        if cab.estado == "CONCILIADA" {
            return Err(ConteoError::ConteoYaConciliado(conciliacion_id));
        }

        // 2. Validar que el almacén pertenezca a la sucursal de la conciliación (o sea almacén GENERAL)
        let almacen_valido: Option<bool> = sqlx::query_scalar!(
            r#"
            SELECT activo
            FROM public.almacenes
            WHERE id = $1
              AND activo = true
              AND (sucursal_id = $2 OR sucursal_id IS NULL)
            "#,
            req.almacen_id,
            cab.sucursal_id
        )
        .fetch_optional(&mut *tx)
        .await?;

        if almacen_valido.is_none() {
            return Err(ConteoError::AlmacenInvalido(req.almacen_id));
        }

        // 3. Obtener y bloquear líneas con discrepancia pendiente
        let filtro_lineas: Vec<i64> = req.linea_ids.unwrap_or_default();
        let lineas = sqlx::query!(
            r#"
            SELECT
                id,
                producto_id,
                package_uid,
                batch_number,
                stock_teorico_kardex,
                conteo_fisico,
                inventario_externo,
                diff_fisico_vs_teorico,
                detalle_discrepancia
            FROM public.conciliacion_tres_vias_lineas
            WHERE conciliacion_id = $1
              AND tiene_discrepancia = true
              AND (cardinality($2::bigint[]) = 0 OR id = ANY($2::bigint[]))
            ORDER BY id ASC
            FOR UPDATE
            "#,
            conciliacion_id,
            &filtro_lineas
        )
        .fetch_all(&mut *tx)
        .await?;

        if lineas.is_empty() {
            return Err(ConteoError::SinLineasPendientes(conciliacion_id));
        }

        let ahora = Utc::now();
        let folio_operacion = Uuid::now_v7();
        let referencia_doc = format!("APROB-RAFAGA-{}", cab.fecha_corte.format("%Y%m%d"));

        let mut resultados = Vec::with_capacity(lineas.len());
        let mut lineas_aprobadas = 0usize;
        let mut alertas_outbox_emitidas = 0usize;

        for linea in lineas {
            // Bloquear saldo actual en inventario
            let saldo_vivo = Self::obtener_y_bloquear_saldo(
                &mut tx,
                req.almacen_id,
                linea.producto_id,
                linea.package_uid.as_deref(),
            )
            .await?;

            let base_teorica = if req.recalcular_contra_stock_actual {
                saldo_vivo.cantidad_actual
            } else {
                linea.stock_teorico_kardex
            };

            let diff_a_aplicar = linea.conteo_fisico - base_teorica;
            let batch_final = linea.batch_number.clone().or(saldo_vivo.batch_number.clone());
            let mut kardex_mov_id: Option<i64> = None;
            let mut ajuste_aplicado = false;

            if diff_a_aplicar != Decimal::ZERO {
                let cantidad_abs = diff_a_aplicar.abs();
                let tipo_kardex = if diff_a_aplicar > Decimal::ZERO {
                    "AJUSTE_POSITIVO"
                } else {
                    "AJUSTE_NEGATIVO"
                };

                let (saldo_alm_anterior, saldo_alm_nuevo, cpp_actual) =
                    Self::aplicar_delta_existencia_almacen(
                        &mut tx,
                        req.almacen_id,
                        linea.producto_id,
                        diff_a_aplicar,
                        saldo_vivo.costo_unitario,
                    )
                    .await?;

                if let Some(ref uid) = linea.package_uid {
                    let nuevo_estado_pkg = if linea.conteo_fisico == Decimal::ZERO {
                        "MERMA"
                    } else {
                        "DISPONIBLE"
                    };

                    sqlx::query!(
                        r#"
                        UPDATE public.paquetes_inventario
                        SET cantidad_actual = $2,
                            sucursal_actual_id = $3,
                            estado = $4,
                            actualizado_en = NOW()
                        WHERE package_uid = $1
                        "#,
                        uid,
                        linea.conteo_fisico,
                        cab.sucursal_id,
                        nuevo_estado_pkg
                    )
                    .execute(&mut *tx)
                    .await?;
                }

                let nota_kardex = req
                    .motivo_aprobacion
                    .clone()
                    .or_else(|| linea.detalle_discrepancia.clone())
                    .or_else(|| Some("Aprobación diferida de conteo cíclico en ráfaga".to_string()));

                let mov_id: i64 = sqlx::query_scalar!(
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
                        $5::public.tipo_movimiento_kardex,
                        $6, $7, $8, $9, $10, $11, $12, $13, $14, $15
                    )
                    RETURNING id
                    "#,
                    folio_operacion,
                    req.almacen_id,
                    linea.producto_id,
                    req.aprobado_por_id,
                    tipo_kardex as _,
                    referencia_doc,
                    cantidad_abs,
                    saldo_alm_anterior,
                    saldo_alm_nuevo,
                    cpp_actual,
                    cpp_actual,
                    nota_kardex,
                    linea.package_uid,
                    batch_final,
                    saldo_vivo.expiration_date
                )
                .fetch_one(&mut *tx)
                .await?;

                kardex_mov_id = Some(mov_id);
                ajuste_aplicado = true;
                lineas_aprobadas += 1;
            }

            // Actualizar línea de conciliación marcándola como resuelta (`tiene_discrepancia = false`)
            let detalle_aprobacion = format!(
                "Aprobado por {} | Base teórica: {}, Físico: {}, Ajuste: {} (Kardex ID: {:?})",
                req.aprobado_por_id,
                base_teorica,
                linea.conteo_fisico,
                diff_a_aplicar,
                kardex_mov_id
            );

            sqlx::query!(
                r#"
                UPDATE public.conciliacion_tres_vias_lineas
                SET stock_teorico_kardex = $2,
                    diff_fisico_vs_teorico = $3,
                    diff_externo_vs_teorico = inventario_externo - $2,
                    tiene_discrepancia = false,
                    detalle_discrepancia = $4
                WHERE id = $1
                "#,
                linea.id,
                base_teorica,
                diff_a_aplicar,
                detalle_aprobacion
            )
            .execute(&mut *tx)
            .await?;

            // Emitir evento Outbox hacia n8n/Metrc confirmando el ajuste aprobado
            let mut alerta_generada = false;
            if ajuste_aplicado {
                let payload = json!({
                    "conciliacion_id": conciliacion_id,
                    "linea_id": linea.id,
                    "folio_operacion": folio_operacion,
                    "sucursal_id": cab.sucursal_id,
                    "almacen_id": req.almacen_id,
                    "producto_id": linea.producto_id,
                    "package_uid": linea.package_uid,
                    "batch_number": batch_final,
                    "stock_teorico_kardex": base_teorica.to_string(),
                    "conteo_fisico": linea.conteo_fisico.to_string(),
                    "diferencia_kardex_fisico": diff_a_aplicar.to_string(),
                    "ajuste_aplicado": true,
                    "kardex_movimiento_id": kardex_mov_id,
                    "aprobado_por_id": req.aprobado_por_id,
                    "origen": "aprobacion_diferida_conteo"
                });

                sqlx::query!(
                    r#"
                    INSERT INTO public.outbox_eventos (
                        topico,
                        payload,
                        estado,
                        intentos,
                        siguiente_intento_en
                    )
                    VALUES ('inventario.conciliacion.alerta', $1, 'PENDIENTE'::public.estado_outbox, 0, NOW())
                    "#,
                    payload
                )
                .execute(&mut *tx)
                .await?;

                alerta_generada = true;
                alertas_outbox_emitidas += 1;
            }

            resultados.push(LineaResultadoConteo {
                linea_id: linea.id,
                producto_id: linea.producto_id,
                package_uid: linea.package_uid,
                batch_number: batch_final,
                stock_teorico_kardex: base_teorica,
                conteo_fisico: linea.conteo_fisico,
                diff_fisico_vs_teorico: diff_a_aplicar,
                ajuste_aplicado,
                kardex_movimiento_id: kardex_mov_id,
                alerta_generada,
            });
        }

        // 4. Verificar si aún quedan líneas con discrepancia en esta conciliación
        let pendientes_restantes: i64 = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*)
            FROM public.conciliacion_tres_vias_lineas
            WHERE conciliacion_id = $1 AND tiene_discrepancia = true
            "#,
            conciliacion_id
        )
        .fetch_one(&mut *tx)
        .await?
        .unwrap_or(0);

        let estado_actual = if pendientes_restantes == 0 {
            "CONCILIADA"
        } else {
            "CON_DIFERENCIAS"
        };

        sqlx::query!(
            r#"
            UPDATE public.conciliaciones_tres_vias
            SET estado = $2
            WHERE id = $1
            "#,
            conciliacion_id,
            estado_actual
        )
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(AprobarConteoResponse {
            conciliacion_id,
            folio_operacion,
            almacen_id: req.almacen_id,
            estado_anterior: cab.estado,
            estado_actual: estado_actual.to_string(),
            lineas_aprobadas,
            lineas_pendientes_restantes: pendientes_restantes,
            alertas_outbox_emitidas,
            aprobado_en: ahora,
            detalles: resultados,
        })
    }

    fn consolidar_lecturas(items: Vec<LecturaRafagaItem>) -> Vec<LecturaRafagaItem> {
        let mut mapa: HashMap<(Uuid, Option<String>), LecturaRafagaItem> =
            HashMap::with_capacity(items.len());

        for item in items {
            let clave = (item.producto_id, item.package_uid.clone());
            mapa.entry(clave)
                .and_modify(|existente| {
                    existente.cantidad_fisica += item.cantidad_fisica;
                    if existente.batch_number.is_none() {
                        existente.batch_number = item.batch_number.clone();
                    }
                    if existente.notas.is_none() {
                        existente.notas = item.notas.clone();
                    }
                })
                .or_insert(item);
        }

        mapa.into_values().collect()
    }

    async fn obtener_y_bloquear_saldo(
        tx: &mut Transaction<'_, Postgres>,
        almacen_id: Uuid,
        producto_id: Uuid,
        package_uid: Option<&str>,
    ) -> Result<SaldoBloqueado, ConteoError> {
        if let Some(uid) = package_uid {
            let pkg = sqlx::query!(
                r#"
                SELECT producto_id, cantidad_actual, costo_unitario, batch_number, expiration_date
                FROM public.paquetes_inventario
                WHERE package_uid = $1
                FOR UPDATE
                "#,
                uid
            )
            .fetch_optional(&mut **tx)
            .await?;

            let Some(p) = pkg else {
                return Err(ConteoError::PaqueteInvalido(uid.to_string()));
            };

            if p.producto_id != producto_id {
                return Err(ConteoError::PaqueteInvalido(uid.to_string()));
            }

            return Ok(SaldoBloqueado {
                cantidad_actual: p.cantidad_actual,
                costo_unitario: p.costo_unitario,
                batch_number: Some(p.batch_number),
                expiration_date: p.expiration_date,
            });
        }

        let exist = sqlx::query!(
            r#"
            SELECT cantidad_disponible, costo_promedio_ponderado
            FROM public.existencias_actuales
            WHERE almacen_id = $1 AND producto_id = $2
            FOR UPDATE
            "#,
            almacen_id,
            producto_id
        )
        .fetch_optional(&mut **tx)
        .await?;

        Ok(match exist {
            Some(e) => SaldoBloqueado {
                cantidad_actual: e.cantidad_disponible,
                costo_unitario: e.costo_promedio_ponderado,
                batch_number: None,
                expiration_date: None,
            },
            None => SaldoBloqueado {
                cantidad_actual: Decimal::ZERO,
                costo_unitario: Decimal::ZERO,
                batch_number: None,
                expiration_date: None,
            },
        })
    }

    async fn aplicar_delta_existencia_almacen(
        tx: &mut Transaction<'_, Postgres>,
        almacen_id: Uuid,
        producto_id: Uuid,
        delta: Decimal,
        costo_referencia: Decimal,
    ) -> Result<(Decimal, Decimal, Decimal), sqlx::Error> {
        let actual = sqlx::query!(
            r#"
            SELECT cantidad_disponible, costo_promedio_ponderado
            FROM public.existencias_actuales
            WHERE almacen_id = $1 AND producto_id = $2
            FOR UPDATE
            "#,
            almacen_id,
            producto_id
        )
        .fetch_optional(&mut **tx)
        .await?;

        let (saldo_anterior, cpp) = match actual {
            Some(row) => (row.cantidad_disponible, row.costo_promedio_ponderado),
            None => (Decimal::ZERO, costo_referencia),
        };

        let saldo_nuevo = (saldo_anterior + delta).max(Decimal::ZERO);

        sqlx::query!(
            r#"
            INSERT INTO public.existencias_actuales (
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
                ultima_actualizacion = NOW()
            "#,
            almacen_id,
            producto_id,
            saldo_nuevo,
            cpp
        )
        .execute(&mut **tx)
        .await?;

        Ok((saldo_anterior, saldo_nuevo, cpp))
    }
}
