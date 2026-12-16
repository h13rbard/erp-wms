use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ErrorPosImportSvc {
    #[error("SHA-256 inválido: debe tener 64 caracteres hexadecimales")]
    HashInvalido,
    #[error("La sucursal {0} no existe o está inactiva")]
    SucursalNoValida(Uuid),
    #[error("Debe enviarse `lineas` no vacías o `csv_contenido` válido")]
    SinLineasParaImportar,
    #[error("Error de formato en CSV (línea {linea}): {detalle}")]
    CsvInvalido { linea: usize, detalle: String },
    #[error("Cantidad inválida en línea {linea}: debe ser mayor que cero")]
    CantidadInvalida { linea: u32 },
    #[error("package_uid excede 24 caracteres en línea {linea}")]
    PackageUidInvalido { linea: u32 },
    #[error("Error de base de datos en ingesta POS: {0}")]
    Db(#[from] sqlx::Error),
    #[error("Error serializando payload de outbox: {0}")]
    Serializacion(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Deserialize)]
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
    pub archivo_sha256: String,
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

#[derive(Debug, Serialize)]
struct PayloadReabastecimientoN8n {
    evento: &'static str,
    lote_importacion_id: Uuid,
    folio_operacion: Uuid,
    sucursal_id: Uuid,
    fecha_corte: NaiveDate,
    productos_vendidos: Vec<ResumenProductoVendido>,
}

#[derive(Debug, Serialize)]
struct ResumenProductoVendido {
    producto_id: Uuid,
    cantidad_vendida: Decimal,
    saldo_restante_sucursal: Decimal,
    package_uids: Vec<String>,
}

struct AcumuladoProducto {
    cantidad_vendida: Decimal,
    saldo_restante: Decimal,
    package_uids: HashSet<String>,
}

pub async fn ejecutar_ingesta_pos_sales(
    pool: &PgPool,
    req: ImportarVentasPosRequest,
) -> Result<ImportarVentasPosResponse, ErrorPosImportSvc> {
    let sha_normalizado = req.archivo_sha256.trim().to_lowercase();
    if sha_normalizado.len() != 64 || !sha_normalizado.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ErrorPosImportSvc::HashInvalido);
    }

    let lineas = resolver_lineas(req.csv_contenido.as_deref(), req.lineas)?;
    if lineas.is_empty() {
        return Err(ErrorPosImportSvc::SinLineasParaImportar);
    }

    for linea in &lineas {
        if linea.cantidad <= Decimal::ZERO {
            return Err(ErrorPosImportSvc::CantidadInvalida {
                linea: linea.numero_linea,
            });
        }
        if let Some(uid) = &linea.package_uid {
            if uid.trim().is_empty() || uid.trim().len() > 24 {
                return Err(ErrorPosImportSvc::PackageUidInvalido {
                    linea: linea.numero_linea,
                });
            }
        }
    }

    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    // 1. Validar que la sucursal exista y esté activa
    let sucursal_activa: Option<bool> = sqlx::query_scalar!(
        "SELECT activa FROM sucursales WHERE id = $1",
        req.sucursal_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    if sucursal_activa != Some(true) {
        return Err(ErrorPosImportSvc::SucursalNoValida(req.sucursal_id));
    }
    
    // Resolver almacen_id despues de validar sucursal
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
    .ok_or(ErrorPosImportSvc::SucursalNoValida(req.sucursal_id))?;

    // 2. Control de idempotencia por (sucursal_id, fecha_corte, archivo_sha256)
    let lote_id = Uuid::now_v7();
    let total_lineas_i32 = i32::try_from(lineas.len()).unwrap_or(i32::MAX);

    let insertado: Option<Uuid> = sqlx::query_scalar!(
        r#"
        INSERT INTO ingesta_pos_lotes (
            id, sucursal_id, fecha_corte, archivo_sha256, nombre_archivo, total_lineas, estado
        )
        VALUES ($1, $2, $3, $4, $5, $6, 'PROCESADO')
        ON CONFLICT (sucursal_id, fecha_corte, archivo_sha256) DO NOTHING
        RETURNING id
        "#,
        lote_id,
        req.sucursal_id,
        req.fecha_corte,
        sha_normalizado,
        req.nombre_archivo,
        total_lineas_i32
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(lote_activo_id) = insertado else {
        let existente_id: Uuid = sqlx::query_scalar!(
            r#"
            SELECT id
            FROM ingesta_pos_lotes
            WHERE sucursal_id = $1
              AND fecha_corte = $2
              AND archivo_sha256 = $3
            "#,
            req.sucursal_id,
            req.fecha_corte,
            sha_normalizado
        )
        .fetch_one(&mut *tx)
        .await?;

        tx.commit().await?;

        return Ok(ImportarVentasPosResponse {
            lote_importacion_id: existente_id,
            folio_operacion: Uuid::nil(),
            idempotente_omitido: true,
            lineas_procesadas: 0,
            eventos_reabastecimiento_encolados: 0,
        });
    };

    // 3. Descontar inventario en Kardex y paquetes (si aplica)
    let folio_operacion = Uuid::now_v7();
    let mut resumen_por_producto: HashMap<Uuid, AcumuladoProducto> = HashMap::new();

    for linea in &lineas {
        let uid_opt = linea
            .package_uid
            .as_deref()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty());

        let lote_opt = linea
            .batch_number
            .as_deref()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        // Bloquea existencia actual de la sucursal/producto
        let existencia = sqlx::query!(
            r#"
            SELECT cantidad_disponible, costo_promedio_ponderado
            FROM existencias_actuales
            WHERE almacen_id = $1 AND producto_id = $2
            FOR UPDATE
            "#,
            almacen_id,
            linea.producto_id
        )
        .fetch_optional(&mut *tx)
        .await?;

        let (saldo_anterior, costo_promedio_actual) = match existencia {
            Some(row) => (row.cantidad_disponible, row.costo_promedio_ponderado),
            None => (Decimal::ZERO, Decimal::ZERO),
        };

        let saldo_nuevo = saldo_anterior - linea.cantidad;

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
            linea.producto_id,
            saldo_nuevo,
            costo_promedio_actual
        )
        .execute(&mut *tx)
        .await?;

        if let Some(ref uid) = uid_opt {
            sqlx::query!(
                r#"
                UPDATE paquetes_inventario
                SET cantidad_actual = GREATEST(cantidad_actual - $1, 0),
                    estado = CASE
                        WHEN GREATEST(cantidad_actual - $1, 0) = 0 THEN 'VENDIDO'
                        ELSE estado
                    END,
                    actualizado_en = NOW()
                WHERE package_uid = $2
                "#,
                linea.cantidad,
                uid
            )
            .execute(&mut *tx)
            .await?;
        }

        let ref_doc = format!("POS-{}-{}", req.fecha_corte, linea.ticket_ref.trim());
        let notas_mov = format!(
            "Corte POS {} línea {} (lote_ingesta={})",
            req.fecha_corte, linea.numero_linea, lote_activo_id
        );

        sqlx::query!(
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
                notas,
                package_uid,
                batch_number
            )
            VALUES (
                $1, $2, $3, $4,
                'SALIDA_VENTA'::tipo_movimiento_kardex,
                $5, $6, $7, $8, $9, $10, $11, $12, $13
            )
            "#,
            folio_operacion,
            almacen_id,
            linea.producto_id,
            req.usuario_id,
            ref_doc,
            linea.cantidad,
            saldo_anterior,
            saldo_nuevo,
            costo_promedio_actual,
            costo_promedio_actual,
            notas_mov,
            uid_opt,
            lote_opt
        )
        .execute(&mut *tx)
        .await?;

        let entry = resumen_por_producto
            .entry(linea.producto_id)
            .or_insert_with(|| AcumuladoProducto {
                cantidad_vendida: Decimal::ZERO,
                saldo_restante: saldo_nuevo,
                package_uids: HashSet::new(),
            });

        entry.cantidad_vendida += linea.cantidad;
        entry.saldo_restante = saldo_nuevo;
        if let Some(uid) = uid_opt {
            entry.package_uids.insert(uid);
        }
    }

    // 4. Emitir evento outbox hacia n8n para evaluar reglas de reabastecimiento
    let productos_vendidos: Vec<ResumenProductoVendido> = resumen_por_producto
        .into_iter()
        .map(|(producto_id, acc)| {
            let mut uids: Vec<String> = acc.package_uids.into_iter().collect();
            uids.sort();
            ResumenProductoVendido {
                producto_id,
                cantidad_vendida: acc.cantidad_vendida,
                saldo_restante_sucursal: acc.saldo_restante,
                package_uids: uids,
            }
        })
        .collect();

    let eventos_encolados = if productos_vendidos.is_empty() {
        0
    } else {
        let payload_outbox = PayloadReabastecimientoN8n {
            evento: "pos.ventas_importadas.evaluar_reabastecimiento",
            lote_importacion_id: lote_activo_id,
            folio_operacion,
            sucursal_id: req.sucursal_id,
            fecha_corte: req.fecha_corte,
            productos_vendidos,
        };

        let payload_json = serde_json::to_value(&payload_outbox)?;

        sqlx::query!(
            r#"
            INSERT INTO outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
            VALUES (
                'inventario.reabastecimiento.evaluar',
                $1,
                'PENDIENTE',
                0,
                NOW()
            )
            "#,
            payload_json
        )
        .execute(&mut *tx)
        .await?;

        1
    };

    let lineas_procesadas = lineas.len();
    tx.commit().await?;

    Ok(ImportarVentasPosResponse {
        lote_importacion_id: lote_activo_id,
        folio_operacion,
        idempotente_omitido: false,
        lineas_procesadas,
        eventos_reabastecimiento_encolados: eventos_encolados,
    })
}

fn resolver_lineas(
    csv_contenido: Option<&str>,
    lineas_json: Option<Vec<LineaVentaPosInput>>,
) -> Result<Vec<LineaVentaPosInput>, ErrorPosImportSvc> {
    if let Some(lineas) = lineas_json {
        if !lineas.is_empty() {
            return Ok(lineas);
        }
    }

    let Some(csv_raw) = csv_contenido else {
        return Ok(Vec::new());
    };

    // Formato esperado CSV (con o sin encabezado):
    // ticket_ref,producto_id,cantidad,package_uid,batch_number,precio_unitario
    let mut resultado = Vec::new();
    for (idx, fila) in csv_raw.lines().enumerate() {
        let linea_num = idx + 1;
        let trimmed = fila.trim();
        if trimmed.is_empty() {
            continue;
        }
        if idx == 0 && trimmed.to_lowercase().starts_with("ticket_ref") {
            continue;
        }

        let cols: Vec<&str> = trimmed.split(',').map(|c| c.trim()).collect();
        if cols.len() < 3 {
            return Err(ErrorPosImportSvc::CsvInvalido {
                linea: linea_num,
                detalle: "se esperan al menos 3 columnas: ticket_ref,producto_id,cantidad".to_string(),
            });
        }

        let producto_id = Uuid::parse_str(cols[1]).map_err(|e| ErrorPosImportSvc::CsvInvalido {
            linea: linea_num,
            detalle: format!("producto_id UUID inválido: {e}"),
        })?;

        let cantidad =
            cols[2]
                .parse::<Decimal>()
                .map_err(|e| ErrorPosImportSvc::CsvInvalido {
                    linea: linea_num,
                    detalle: format!("cantidad decimal inválida: {e}"),
                })?;

        let package_uid = cols
            .get(3)
            .copied()
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let batch_number = cols
            .get(4)
            .copied()
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let precio_unitario = cols
            .get(5)
            .copied()
            .filter(|s| !s.is_empty())
            .map(|s| {
                s.parse::<Decimal>().map_err(|e| ErrorPosImportSvc::CsvInvalido {
                    linea: linea_num,
                    detalle: format!("precio_unitario decimal inválido: {e}"),
                })
            })
            .transpose()?;

        resultado.push(LineaVentaPosInput {
            numero_linea: u32::try_from(linea_num).unwrap_or(u32::MAX),
            ticket_ref: cols[0].to_string(),
            producto_id,
            package_uid,
            batch_number,
            cantidad,
            precio_unitario,
        });
    }

    Ok(resultado)
}
