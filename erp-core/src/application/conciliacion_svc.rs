use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;
use uuid::Uuid;
use chrono::{DateTime, Utc};
use serde_json::json;

#[derive(Debug, Error)]
pub enum ErrorConciliacionSvc {
    #[error("La sucursal {0} no existe o está inactiva")]
    SucursalNoValida(Uuid),
    #[error("El almacén {0} no existe, está inactivo o no corresponde a la sucursal")]
    AlmacenNoValido(Uuid),
    #[error("La conciliación {0} no existe")]
    ConciliacionNoEncontrada(Uuid),
    #[error("La conciliación {0} ya se encuentra en estado CONCILIADA")]
    ConciliacionYaCerrada(Uuid),
    #[error("No existen líneas con discrepancia pendiente en la conciliación {0}")]
    SinDiscrepanciasPendientes(Uuid),
    #[error("package_uid inválido o no encontrado: {0}")]
    PackageUidInvalido(String),
    #[error("SKU '{sku}' no encontrado en catálogo para el paquete Metrc {package_uid}")]
    ProductoMetrcNoMapeado { sku: String, package_uid: String },
    #[error("Regla de conciliación inválida: {0}")]
    ValidacionNegocio(String),
    #[error("Cantidad negativa en {fuente} para producto {producto_id}: {cantidad}")]
    CantidadNegativa {
        fuente: &'static str,
        producto_id: Uuid,
        cantidad: Decimal,
    },
    #[error("Error de base de datos en conciliación: {0}")]
    Db(#[from] sqlx::Error),
    #[error("Error serializando payload de alerta outbox: {0}")]
    Serializacion(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Deserialize)]
pub struct RegistroConteoFisicoInput {
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub cantidad_fisica: Decimal,
}

#[derive(Debug, Clone, Deserialize)]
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
    pub detalle_discrepancia: String,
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

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ClaveConciliacion {
    producto_id: Uuid,
    /// `None` representa fila agregada por SKU; `Some(uid)` representa paquete rastreable.
    package_uid: Option<String>,
}

#[derive(Debug, Default, Clone)]
struct AcumuladorTresVias {
    batch_number: Option<String>,
    stock_teorico: Decimal,
    conteo_fisico: Decimal,
    inventario_externo: Decimal,
}

#[derive(Debug, Serialize)]
struct PayloadAlertaConciliacionN8n<'a> {
    evento: &'static str,
    conciliacion_id: Uuid,
    sucursal_id: Uuid,
    fecha_corte: NaiveDate,
    origen_externo: &'a str,
    total_lineas_evaluadas: usize,
    total_discrepancias: usize,
    discrepancias: &'a [DiscrepanciaTresViasItem],
}

pub async fn ejecutar_conciliacion_tres_vias(
    pool: &PgPool,
    req: EjecutarConciliacionTresViasRequest,
) -> Result<EjecutarConciliacionTresViasResponse, ErrorConciliacionSvc> {
    for item in &req.conteo_fisico {
        if item.cantidad_fisica < Decimal::ZERO {
            return Err(ErrorConciliacionSvc::CantidadNegativa {
                fuente: "conteo_fisico",
                producto_id: item.producto_id,
                cantidad: item.cantidad_fisica,
            });
        }
        if let Some(uid) = normalizar_uid(item.package_uid.as_deref())? {
            if uid.len() > 24 {
                return Err(ErrorConciliacionSvc::PackageUidInvalido(uid));
            }
        }
    }

    for item in &req.inventario_externo {
        if item.cantidad_externa < Decimal::ZERO {
            return Err(ErrorConciliacionSvc::CantidadNegativa {
                fuente: "inventario_externo",
                producto_id: item.producto_id,
                cantidad: item.cantidad_externa,
            });
        }
        if let Some(uid) = normalizar_uid(item.package_uid.as_deref())? {
            if uid.len() > 24 {
                return Err(ErrorConciliacionSvc::PackageUidInvalido(uid));
            }
        }
    }

    let origen_externo = req
        .origen_externo
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("METRC")
        .to_uppercase();

    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    let sucursal_activa: Option<bool> = sqlx::query_scalar!(
        "SELECT activa FROM sucursales WHERE id = $1",
        req.sucursal_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    if sucursal_activa != Some(true) {
        return Err(ErrorConciliacionSvc::SucursalNoValida(req.sucursal_id));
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
    .ok_or(ErrorConciliacionSvc::SucursalNoValida(req.sucursal_id))?;

    let mut mapa: BTreeMap<ClaveConciliacion, AcumuladorTresVias> = BTreeMap::new();
    let mut productos_con_paquetes: BTreeSet<Uuid> = BTreeSet::new();

    // 1. Cargar paquetes activos/en sucursal desde `paquetes_inventario`
    let paquetes_db = sqlx::query!(
        r#"
        SELECT package_uid, producto_id, batch_number, cantidad_actual
        FROM paquetes_inventario
        WHERE sucursal_actual_id = $1
          AND estado IN ('DISPONIBLE', 'EN_TRANSITO', 'BLOQUEADO')
        "#,
        req.sucursal_id
    )
    .fetch_all(&mut *tx)
    .await?;

    for pkg in paquetes_db {
        let uid_norm = pkg.package_uid.trim().to_uppercase();
        let clave = ClaveConciliacion {
            producto_id: pkg.producto_id,
            package_uid: Some(uid_norm),
        };
        productos_con_paquetes.insert(pkg.producto_id);

        let entry = mapa.entry(clave).or_default();
        if entry.batch_number.is_none() && !pkg.batch_number.trim().is_empty() {
            entry.batch_number = Some(pkg.batch_number);
        }
        entry.stock_teorico += pkg.cantidad_actual;
    }

    // 2. Cargar existencias teóricas por SKU desde `existencias_actuales`
    let existencias_db = sqlx::query!(
        r#"
        SELECT producto_id, cantidad_disponible
        FROM existencias_actuales
        WHERE almacen_id = $1
        "#,
        almacen_id
    )
    .fetch_all(&mut *tx)
    .await?;

    for ex in existencias_db {
        // Si el producto opera por paquetes rastreables en esta sucursal, su teórico ya viene
        // desglosado por package_uid desde `paquetes_inventario`; solo usamos `existencias_actuales`
        // para productos sin paquetes (SKU a granel / sin UID).
        if !productos_con_paquetes.contains(&ex.producto_id) {
            let clave = ClaveConciliacion {
                producto_id: ex.producto_id,
                package_uid: None,
            };
            let entry = mapa.entry(clave).or_default();
            entry.stock_teorico = ex.cantidad_disponible;
        }
    }

    // 3. Acumular conteo físico (RFID / barcode)
    for item in req.conteo_fisico {
        let uid_norm = normalizar_uid(item.package_uid.as_deref())?;
        let clave = ClaveConciliacion {
            producto_id: item.producto_id,
            package_uid: uid_norm,
        };
        let entry = mapa.entry(clave).or_default();
        if let Some(lote) = item.batch_number.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            entry.batch_number = Some(lote.to_string());
        }
        entry.conteo_fisico += item.cantidad_fisica;
    }

    // 4. Acumular inventario oficial externo (ej. Metrc)
    for item in req.inventario_externo {
        let uid_norm = normalizar_uid(item.package_uid.as_deref())?;
        let clave = ClaveConciliacion {
            producto_id: item.producto_id,
            package_uid: uid_norm,
        };
        let entry = mapa.entry(clave).or_default();
        if let Some(lote) = item.batch_number.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            if entry.batch_number.is_none() {
                entry.batch_number = Some(lote.to_string());
            }
        }
        entry.inventario_externo += item.cantidad_externa;
    }

    // 5. Calcular diferencias exactas con `Decimal` y detectar discrepancias
    let mut discrepancias: Vec<DiscrepanciaTresViasItem> = Vec::new();
    let total_lineas_evaluadas = mapa.len();

    struct LineaPersistir {
        clave: ClaveConciliacion,
        acc: AcumuladorTresVias,
        diff_fis_teo: Decimal,
        diff_ext_teo: Decimal,
        diff_fis_ext: Decimal,
        tiene_discrepancia: bool,
        detalle: Option<String>,
    }

    let mut lineas_a_persistir: Vec<LineaPersistir> = Vec::with_capacity(total_lineas_evaluadas);

    for (clave, acc) in mapa {
        let diff_fis_teo = acc.conteo_fisico - acc.stock_teorico;
        let diff_ext_teo = acc.inventario_externo - acc.stock_teorico;
        let diff_fis_ext = acc.conteo_fisico - acc.inventario_externo;

        let tiene_discrepancia = diff_fis_teo != Decimal::ZERO
            || diff_ext_teo != Decimal::ZERO
            || diff_fis_ext != Decimal::ZERO;

        let detalle = if tiene_discrepancia {
            let mut motivos = Vec::new();
            if diff_fis_teo != Decimal::ZERO {
                motivos.push(format!("físico vs kardex={diff_fis_teo}"));
            }
            if diff_ext_teo != Decimal::ZERO {
                motivos.push(format!("{origen_externo} vs kardex={diff_ext_teo}"));
            }
            if diff_fis_ext != Decimal::ZERO {
                motivos.push(format!("físico vs {origen_externo}={diff_fis_ext}"));
            }
            Some(motivos.join("; "))
        } else {
            None
        };

        if tiene_discrepancia {
            discrepancias.push(DiscrepanciaTresViasItem {
                producto_id: clave.producto_id,
                package_uid: clave.package_uid.clone(),
                batch_number: acc.batch_number.clone(),
                stock_teorico_kardex: acc.stock_teorico,
                conteo_fisico: acc.conteo_fisico,
                inventario_externo: acc.inventario_externo,
                diff_fisico_vs_teorico: diff_fis_teo,
                diff_externo_vs_teorico: diff_ext_teo,
                diff_fisico_vs_externo: diff_fis_ext,
                detalle_discrepancia: detalle.clone().unwrap_or_default(),
            });
        }

        lineas_a_persistir.push(LineaPersistir {
            clave,
            acc,
            diff_fis_teo,
            diff_ext_teo,
            diff_fis_ext,
            tiene_discrepancia,
            detalle,
        });
    }

    let total_discrepancias = discrepancias.len();
    let estado_conciliacion = if total_discrepancias > 0 {
        "CON_DIFERENCIAS"
    } else {
        "CONCILIADA"
    };

    // 6. Upsert de cabecera de conciliación y reemplazo limpio de líneas
    let conciliacion_id: Uuid = sqlx::query_scalar!(
        r#"
        INSERT INTO conciliaciones_tres_vias (
            sucursal_id, fecha_corte, origen_externo, estado, generado_por
        )
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (sucursal_id, fecha_corte, origen_externo)
        DO UPDATE SET
            estado = EXCLUDED.estado,
            generado_por = EXCLUDED.generado_por
        RETURNING id
        "#,
        req.sucursal_id,
        req.fecha_corte,
        origen_externo,
        estado_conciliacion,
        req.usuario_id
    )
    .fetch_one(&mut *tx)
    .await?;

    sqlx::query!(
        "DELETE FROM conciliacion_tres_vias_lineas WHERE conciliacion_id = $1",
        conciliacion_id
    )
    .execute(&mut *tx)
    .await?;

    for lp in &lineas_a_persistir {
        sqlx::query!(
            r#"
            INSERT INTO conciliacion_tres_vias_lineas (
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
            "#,
            conciliacion_id,
            lp.clave.producto_id,
            lp.clave.package_uid,
            lp.acc.batch_number,
            lp.acc.stock_teorico,
            lp.acc.conteo_fisico,
            lp.acc.inventario_externo,
            lp.diff_fis_teo,
            lp.diff_ext_teo,
            lp.diff_fis_ext,
            lp.tiene_discrepancia,
            lp.detalle
        )
        .execute(&mut *tx)
        .await?;
    }

    // 7. Emitir alerta en `outbox_eventos` hacia n8n cuando existan diferencias
    let alerta_outbox_emitida = if total_discrepancias > 0 {
        let payload_alerta = PayloadAlertaConciliacionN8n {
            evento: "inventario.conciliacion_tres_vias.discrepancias_detectadas",
            conciliacion_id,
            sucursal_id: req.sucursal_id,
            fecha_corte: req.fecha_corte,
            origen_externo: &origen_externo,
            total_lineas_evaluadas,
            total_discrepancias,
            discrepancias: &discrepancias,
        };

        let payload_json = serde_json::to_value(&payload_alerta)?;

        sqlx::query!(
            r#"
            INSERT INTO outbox_eventos (topico, payload, estado, intentos, siguiente_intento_en)
            VALUES (
                'inventario.conciliacion.alerta',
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

        true
    } else {
        false
    };

    tx.commit().await?;

    Ok(EjecutarConciliacionTresViasResponse {
        conciliacion_id,
        estado: estado_conciliacion.to_string(),
        total_lineas_evaluadas,
        total_discrepancias,
        alerta_outbox_emitida,
        discrepancias,
    })
}

fn normalizar_uid(uid: Option<&str>) -> Result<Option<String>, ErrorConciliacionSvc> {
    let Some(raw) = uid else {
        return Ok(None);
    };
    let norm = raw.trim().to_uppercase();
    if norm.is_empty() {
        return Ok(None);
    }
    if norm.len() > 24 {
        return Err(ErrorConciliacionSvc::PackageUidInvalido(norm));
    }
    Ok(Some(norm))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TipoDiscrepanciaTresVias {
    PendienteReporteMetrc,
    MermaOErrorConteo,
    DesfasePosLocal,
    DescuadreTotal,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RegistroMetrcNativoInput {
    /// Label RFID de 24 caracteres en Metrc (`package_uid`)
    pub label: String,
    /// Opcional: SKU del producto en ERP si aún no existe en `paquetes_inventario`
    pub item_sku: Option<String>,
    pub producto_id: Option<Uuid>,
    pub production_batch_number: Option<String>,
    pub quantity: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct EjecutarConciliacionMetrcRequest {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    /// Si es true, toma las cantidades físicas ya registradas en `CONTEO_CICLICO_RAFAGA` para esa fecha/sucursal
    #[serde(default = "default_true")]
    pub importar_conteo_rafaga_del_dia: bool,
    #[serde(default)]
    pub conteo_fisico_adicional: Vec<RegistroConteoFisicoInput>,
    pub paquetes_metrc: Vec<RegistroMetrcNativoInput>,
}

fn default_true() -> bool {
    true
}

pub fn diagnosticar_discrepancia_tres_vias(
    diff_fis_teo: Decimal,
    diff_ext_teo: Decimal,
    diff_fis_ext: Decimal,
    origen_externo: &str,
) -> (TipoDiscrepanciaTresVias, String) {
    if diff_fis_teo == Decimal::ZERO && diff_ext_teo != Decimal::ZERO {
        (
            TipoDiscrepanciaTresVias::PendienteReporteMetrc,
            format!(
                "[PENDIENTE_REPORTE_{origen_externo}] Físico = Kardex, pero {origen_externo} difiere por {diff_ext_teo} (revisar ventas/ajustes sin transmitir)"
            ),
        )
    } else if diff_ext_teo == Decimal::ZERO && diff_fis_teo != Decimal::ZERO {
        (
            TipoDiscrepanciaTresVias::MermaOErrorConteo,
            format!(
                "[MERMA_O_ERROR_CONTEO] {origen_externo} = Kardex, pero físico difiere por {diff_fis_teo} (verificar merma o reconteo en piso)"
            ),
        )
    } else if diff_fis_ext == Decimal::ZERO && diff_fis_teo != Decimal::ZERO {
        (
            TipoDiscrepanciaTresVias::DesfasePosLocal,
            format!(
                "[DESFASE_POS_LOCAL] Físico = {origen_externo}, pero Kardex local difiere por {diff_fis_teo} (revisar ingesta POS o traspaso en tránsito)"
            ),
        )
    } else {
        (
            TipoDiscrepanciaTresVias::DescuadreTotal,
            format!(
                "[DESCUADRE_TOTAL] Tres fuentes desalineadas: físico vs kardex={diff_fis_teo}, {origen_externo} vs kardex={diff_ext_teo}, físico vs {origen_externo}={diff_fis_ext}"
            ),
        )
    }
}

pub async fn ejecutar_conciliacion_con_metrc(
    pool: &PgPool,
    req: EjecutarConciliacionMetrcRequest,
) -> Result<EjecutarConciliacionTresViasResponse, ErrorConciliacionSvc> {
    let mut conteo_combinado = req.conteo_fisico_adicional;

    // 1. Cargar automáticamente el conteo físico en ráfaga del día si existe
    if req.importar_conteo_rafaga_del_dia {
        let lineas_rafaga = sqlx::query!(
            r#"
            SELECT l.producto_id, l.package_uid, l.batch_number, l.conteo_fisico
            FROM public.conciliaciones_tres_vias c
            INNER JOIN public.conciliacion_tres_vias_lineas l
                ON l.conciliacion_id = c.id
            WHERE c.sucursal_id = $1
              AND c.fecha_corte = $2
              AND c.origen_externo = 'CONTEO_CICLICO_RAFAGA'
            "#,
            req.sucursal_id,
            req.fecha_corte
        )
        .fetch_all(pool)
        .await?;

        for lr in lineas_rafaga {
            conteo_combinado.push(RegistroConteoFisicoInput {
                producto_id: lr.producto_id,
                package_uid: lr.package_uid,
                batch_number: lr.batch_number,
                cantidad_fisica: lr.conteo_fisico,
            });
        }
    }

    // 2. Resolver `producto_id` de cada paquete Metrc usando `paquetes_inventario` o `productos.sku`
    let mut inventario_externo = Vec::with_capacity(req.paquetes_metrc.len());

    for pkg in req.paquetes_metrc {
        let uid_norm = normalizar_uid(Some(&pkg.label))?
            .ok_or_else(|| ErrorConciliacionSvc::PackageUidInvalido(pkg.label.clone()))?;

        let producto_resuelto = if let Some(pid) = pkg.producto_id {
            pid
        } else if let Some(pid_pkg) = sqlx::query_scalar!(
            "SELECT producto_id FROM public.paquetes_inventario WHERE package_uid = $1",
            uid_norm
        )
        .fetch_optional(pool)
        .await?
        {
            pid_pkg
        } else if let Some(ref sku) = pkg.item_sku {
          sqlx::query_scalar!(
              "SELECT id FROM public.productos WHERE sku = $1 LIMIT 1",
              sku.trim()
          )
          .fetch_optional(pool)
          .await?
          .ok_or_else(|| ErrorConciliacionSvc::ProductoMetrcNoMapeado {
              sku: sku.clone(),
              package_uid: uid_norm.clone(),
          })?
      } else {
          return Err(ErrorConciliacionSvc::ValidacionNegocio(format!(
              "Debe proporcionar producto_id o item_sku para el paquete Metrc {uid_norm}"
          )));
      };
        inventario_externo.push(RegistroInventarioExternoInput {
            producto_id: producto_resuelto,
            package_uid: Some(uid_norm),
            batch_number: pkg.production_batch_number,
            cantidad_externa: pkg.quantity,
        });
    }

    // 3. Delegar al motor transaccional de 3 vías con origen_externo = "METRC"
    ejecutar_conciliacion_tres_vias(
        pool,
        EjecutarConciliacionTresViasRequest {
            sucursal_id: req.sucursal_id,
            fecha_corte: req.fecha_corte,
            usuario_id: req.usuario_id,
            origen_externo: Some("METRC".to_string()),
            conteo_fisico: conteo_combinado,
            inventario_externo,
        },
    )
    .await
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EstrategiaResolucionTresVias {
    /// Ajusta Kardex, existencias_actuales y paquetes_inventario al conteo_fisico
    AjustarKardexAFisico,
    /// Ajusta Kardex, existencias_actuales y paquetes_inventario al inventario_externo (Metrc)
    AjustarKardexAExterno,
    /// Mantiene Kardex intacto y marca la línea como resuelta tras reportar el ajuste a Metrc
    MarcarReportadoExterno,
}

#[derive(Debug, Deserialize)]
pub struct ResolucionLineaInput {
    pub linea_id: i64,
    pub estrategia: EstrategiaResolucionTresVias,
    pub notas: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ResolverConciliacionRequest {
    pub almacen_id: Uuid,
    pub resuelto_por_id: Uuid,
    /// Estrategia por defecto aplicada a todas las líneas con discrepancia si `resoluciones` viene vacío
    pub estrategia_global: Option<EstrategiaResolucionTresVias>,
    /// Resoluciones específicas por `linea_id` (tienen prioridad o permiten resolución parcial)
    #[serde(default)]
    pub resoluciones: Vec<ResolucionLineaInput>,
    pub motivo_general: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct LineaResueltaDetalle {
    pub linea_id: i64,
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub estrategia_aplicada: EstrategiaResolucionTresVias,
    pub stock_teorico_anterior: Decimal,
    pub stock_teorico_nuevo: Decimal,
    pub conteo_fisico: Decimal,
    pub inventario_externo: Decimal,
    pub kardex_movimiento_id: Option<i64>,
    pub detalle_resolucion: String,
}

#[derive(Debug, Serialize)]
pub struct ResolverConciliacionResponse {
    pub conciliacion_id: Uuid,
    pub folio_operacion: Uuid,
    pub almacen_id: Uuid,
    pub estado_anterior: String,
    pub estado_actual: String,
    pub lineas_resueltas: usize,
    pub lineas_pendientes_restantes: i64,
    pub eventos_outbox_emitidos: usize,
    pub resuelto_en: DateTime<Utc>,
    pub detalles: Vec<LineaResueltaDetalle>,
}

#[derive(Debug, Deserialize)]
pub struct ConsultaConciliacionQuery {
    #[serde(default)]
    pub solo_discrepancias: bool,
}

#[derive(Debug, Serialize)]
pub struct ConciliacionLineaDetalleDto {
    pub id: i64,
    pub producto_id: Uuid,
    pub package_uid: Option<String>,
    pub batch_number: Option<String>,
    pub stock_teorico_kardex: Decimal,
    pub conteo_fisico: Decimal,
    pub inventario_externo: Decimal,
    pub diff_fisico_vs_teorico: Decimal,
    pub diff_externo_vs_teorico: Decimal,
    pub diff_fisico_vs_externo: Decimal,
    pub tiene_discrepancia: bool,
    pub detalle_discrepancia: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ConciliacionDetalleResponse {
    pub id: Uuid,
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub origen_externo: String,
    pub estado: String,
    pub generado_por: Uuid,
    pub creado_en: DateTime<Utc>,
    pub total_lineas: usize,
    pub total_discrepancias: usize,
    pub lineas: Vec<ConciliacionLineaDetalleDto>,
}

pub async fn resolver_conciliacion_tres_vias(
    pool: &PgPool,
    conciliacion_id: Uuid,
    req: ResolverConciliacionRequest,
) -> Result<ResolverConciliacionResponse, ErrorConciliacionSvc> {
    if req.resoluciones.is_empty() && req.estrategia_global.is_none() {
      return Err(ErrorConciliacionSvc::ValidacionNegocio(
          "Debe especificar `estrategia_global` o al menos una entrada en `resoluciones`"
              .to_string(),
      ));
    }

    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    let cab = sqlx::query!(
      r#"
      SELECT sucursal_id, fecha_corte, origen_externo, estado
      FROM public.conciliaciones_tres_vias
      WHERE id = $1
      FOR UPDATE
      "#,
      conciliacion_id
    )
  .fetch_optional(&mut *tx)
  .await?
  .ok_or(ErrorConciliacionSvc::ConciliacionNoEncontrada(conciliacion_id))?;

    if cab.estado == "CONCILIADA" {
      return Err(ErrorConciliacionSvc::ConciliacionYaCerrada(conciliacion_id));
    }
  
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
      return Err(ErrorConciliacionSvc::AlmacenNoValido(req.almacen_id));
    } 

    let mut mapa_resoluciones: BTreeMap<i64, (EstrategiaResolucionTresVias, Option<String>)> =
        BTreeMap::new();
    for r in &req.resoluciones {
        mapa_resoluciones.insert(r.linea_id, (r.estrategia, r.notas.clone()));
    }

    let ids_filtrados: Vec<i64> = mapa_resoluciones.keys().copied().collect();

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
            detalle_discrepancia
        FROM public.conciliacion_tres_vias_lineas
        WHERE conciliacion_id = $1
          AND tiene_discrepancia = true
          AND (cardinality($2::bigint[]) = 0 OR id = ANY($2::bigint[]))
        ORDER BY id ASC
        FOR UPDATE
        "#,
        conciliacion_id,
        &ids_filtrados
    )
    .fetch_all(&mut *tx)
    .await?;

    if lineas.is_empty() {
      return Err(ErrorConciliacionSvc::SinDiscrepanciasPendientes(conciliacion_id));
    }

    let ahora = Utc::now();
    let folio_operacion = Uuid::now_v7();
    let referencia_doc = format!("RES-3VIAS-{}", cab.fecha_corte.format("%Y%m%d"));

    let mut detalles = Vec::with_capacity(lineas.len());
    let mut eventos_outbox_emitidos = 0usize;

    for linea in lineas {
        let (estrategia, nota_linea) = match mapa_resoluciones.get(&linea.id) {
          Some((est, n)) => (*est, n.clone()),
          None => {
              let est = req.estrategia_global.ok_or_else(|| {
                  ErrorConciliacionSvc::ValidacionNegocio(format!(
                      "Falta estrategia para la línea {}",
                      linea.id
                  ))
              })?;
              (est, None)
          }
      };

        // Bloquear saldo actual en inventario
        let (saldo_vivo, costo_ref, exp_date) = if let Some(ref uid) = linea.package_uid {
            let pkg = sqlx::query!(
                r#"
                SELECT cantidad_actual, costo_unitario, expiration_date
                FROM public.paquetes_inventario
                WHERE package_uid = $1
                FOR UPDATE
                "#,
                uid
            )
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| ErrorConciliacionSvc::PackageUidInvalido(uid.clone()))?;

            (pkg.cantidad_actual, pkg.costo_unitario, pkg.expiration_date)
        } else {
            let ex = sqlx::query!(
                r#"
                SELECT cantidad_disponible, costo_promedio_ponderado
                FROM public.existencias_actuales
                WHERE almacen_id = $1 AND producto_id = $2
                FOR UPDATE
                "#,
                req.almacen_id,
                linea.producto_id
            )
            .fetch_optional(&mut *tx)
            .await?;

            match ex {
                Some(row) => (row.cantidad_disponible, row.costo_promedio_ponderado, None),
                None => (Decimal::ZERO, Decimal::ZERO, None),
            }
        };

        let objetivo_kardex = match estrategia {
            EstrategiaResolucionTresVias::AjustarKardexAFisico => Some(linea.conteo_fisico),
            EstrategiaResolucionTresVias::AjustarKardexAExterno => Some(linea.inventario_externo),
            EstrategiaResolucionTresVias::MarcarReportadoExterno => None,
        };

        let mut kardex_mov_id: Option<i64> = None;
        let mut stock_teorico_final = saldo_vivo;

        if let Some(cantidad_objetivo) = objetivo_kardex {
            let delta = cantidad_objetivo - saldo_vivo;
            if delta != Decimal::ZERO {
                let cantidad_abs = delta.abs();
                let tipo_kardex = if delta > Decimal::ZERO {
                    "AJUSTE_POSITIVO"
                } else {
                    "AJUSTE_NEGATIVO"
                };

                // Actualizar existencias_actuales por almacén/producto
                let ex_alm = sqlx::query!(
                    r#"
                    SELECT cantidad_disponible, costo_promedio_ponderado
                    FROM public.existencias_actuales
                    WHERE almacen_id = $1 AND producto_id = $2
                    FOR UPDATE
                    "#,
                    req.almacen_id,
                    linea.producto_id
                )
                .fetch_optional(&mut *tx)
                .await?;

                let (saldo_alm_ant, cpp) = match ex_alm {
                    Some(r) => (r.cantidad_disponible, r.costo_promedio_ponderado),
                    None => (Decimal::ZERO, costo_ref),
                };

                let saldo_alm_nuevo = (saldo_alm_ant + delta).max(Decimal::ZERO);

                sqlx::query!(
                    r#"
                    INSERT INTO public.existencias_actuales (
                        almacen_id, producto_id, cantidad_disponible, costo_promedio_ponderado, ultima_actualizacion
                    )
                    VALUES ($1, $2, $3, $4, NOW())
                    ON CONFLICT (almacen_id, producto_id)
                    DO UPDATE SET
                        cantidad_disponible = EXCLUDED.cantidad_disponible,
                        ultima_actualizacion = NOW()
                    "#,
                    req.almacen_id,
                    linea.producto_id,
                    saldo_alm_nuevo,
                    cpp
                )
                .execute(&mut *tx)
                .await?;

                if let Some(ref uid) = linea.package_uid {
                    let estado_pkg = if cantidad_objetivo == Decimal::ZERO {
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
                        cantidad_objetivo,
                        cab.sucursal_id,
                        estado_pkg
                    )
                    .execute(&mut *tx)
                    .await?;
                }

                let nota_kardex = nota_linea
                    .clone()
                    .or_else(|| req.motivo_general.clone())
                    .or_else(|| {
                        Some(format!(
                            "Resolución conciliación 3 vías ({:?}) contra {}",
                            estrategia, cab.origen_externo
                        ))
                    });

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
                    req.resuelto_por_id,
                    tipo_kardex as _,
                    referencia_doc,
                    cantidad_abs,
                    saldo_alm_ant,
                    saldo_alm_nuevo,
                    cpp,
                    cpp,
                    nota_kardex,
                    linea.package_uid,
                    linea.batch_number,
                    exp_date
                )
                .fetch_one(&mut *tx)
                .await?;

                kardex_mov_id = Some(mov_id);
                stock_teorico_final = cantidad_objetivo;
            }
        }

        let inv_externo_final = match estrategia {
            EstrategiaResolucionTresVias::MarcarReportadoExterno => linea.conteo_fisico,
            _ => linea.inventario_externo,
        };

        let detalle_resolucion = format!(
            "Resuelta ({:?}) por {} | Teórico: {} -> {}, Físico: {}, {}: {} (Kardex ID: {:?})",
            estrategia,
            req.resuelto_por_id,
            saldo_vivo,
            stock_teorico_final,
            linea.conteo_fisico,
            cab.origen_externo,
            inv_externo_final,
            kardex_mov_id
        );

        sqlx::query!(
            r#"
            UPDATE public.conciliacion_tres_vias_lineas
            SET stock_teorico_kardex = $2,
                inventario_externo = $3,
                diff_fisico_vs_teorico = conteo_fisico - $2,
                diff_externo_vs_teorico = $3 - $2,
                diff_fisico_vs_externo = conteo_fisico - $3,
                tiene_discrepancia = false,
                detalle_discrepancia = $4
            WHERE id = $1
            "#,
            linea.id,
            stock_teorico_final,
            inv_externo_final,
            detalle_resolucion
        )
        .execute(&mut *tx)
        .await?;

        let payload_outbox = json!({
            "evento": "inventario.conciliacion_tres_vias.linea_resuelta",
            "conciliacion_id": conciliacion_id,
            "linea_id": linea.id,
            "folio_operacion": folio_operacion,
            "sucursal_id": cab.sucursal_id,
            "almacen_id": req.almacen_id,
            "origen_externo": cab.origen_externo,
            "producto_id": linea.producto_id,
            "package_uid": linea.package_uid,
            "batch_number": linea.batch_number,
            "estrategia": estrategia,
            "stock_teorico_anterior": saldo_vivo.to_string(),
            "stock_teorico_nuevo": stock_teorico_final.to_string(),
            "conteo_fisico": linea.conteo_fisico.to_string(),
            "inventario_externo": inv_externo_final.to_string(),
            "kardex_movimiento_id": kardex_mov_id,
            "resuelto_por_id": req.resuelto_por_id
        });

        sqlx::query!(
            r#"
            INSERT INTO public.outbox_eventos (
                topico, payload, estado, intentos, siguiente_intento_en
            )
            VALUES ('inventario.conciliacion.alerta', $1, 'PENDIENTE', 0, NOW())
            "#,
            payload_outbox
        )
        .execute(&mut *tx)
        .await?;

        eventos_outbox_emitidos += 1;

        detalles.push(LineaResueltaDetalle {
            linea_id: linea.id,
            producto_id: linea.producto_id,
            package_uid: linea.package_uid,
            batch_number: linea.batch_number,
            estrategia_aplicada: estrategia,
            stock_teorico_anterior: saldo_vivo,
            stock_teorico_nuevo: stock_teorico_final,
            conteo_fisico: linea.conteo_fisico,
            inventario_externo: inv_externo_final,
            kardex_movimiento_id: kardex_mov_id,
            detalle_resolucion,
        });
    }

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

    Ok(ResolverConciliacionResponse {
        conciliacion_id,
        folio_operacion,
        almacen_id: req.almacen_id,
        estado_anterior: cab.estado,
        estado_actual: estado_actual.to_string(),
        lineas_resueltas: detalles.len(),
        lineas_pendientes_restantes: pendientes_restantes,
        eventos_outbox_emitidos,
        resuelto_en: ahora,
        detalles,
    })
}

pub async fn obtener_detalle_conciliacion(
    pool: &PgPool,
    conciliacion_id: Uuid,
    solo_discrepancias: bool,
) -> Result<ConciliacionDetalleResponse, ErrorConciliacionSvc> {
    let cab = sqlx::query!(
      r#"
      SELECT id, sucursal_id, fecha_corte, origen_externo, estado, generado_por, creado_en
      FROM public.conciliaciones_tres_vias
      WHERE id = $1
      "#,
      conciliacion_id
  )
  .fetch_optional(pool)
  .await?
  .ok_or(ErrorConciliacionSvc::ConciliacionNoEncontrada(conciliacion_id))?;
    let rows = sqlx::query!(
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
            diff_externo_vs_teorico,
            diff_fisico_vs_externo,
            tiene_discrepancia,
            detalle_discrepancia
        FROM public.conciliacion_tres_vias_lineas
        WHERE conciliacion_id = $1
          AND ($2::bool = false OR tiene_discrepancia = true)
        ORDER BY tiene_discrepancia DESC, id ASC
        "#,
        conciliacion_id,
        solo_discrepancias
    )
    .fetch_all(pool)
    .await?;

    let mut total_discrepancias = 0usize;
    let mut lineas = Vec::with_capacity(rows.len());

    for r in rows {
        if r.tiene_discrepancia {
            total_discrepancias += 1;
        }
        lineas.push(ConciliacionLineaDetalleDto {
            id: r.id,
            producto_id: r.producto_id,
            package_uid: r.package_uid,
            batch_number: r.batch_number,
            stock_teorico_kardex: r.stock_teorico_kardex,
            conteo_fisico: r.conteo_fisico,
            inventario_externo: r.inventario_externo,
            diff_fisico_vs_teorico: r.diff_fisico_vs_teorico,
            diff_externo_vs_teorico: r.diff_externo_vs_teorico,
            diff_fisico_vs_externo: r.diff_fisico_vs_externo,
            tiene_discrepancia: r.tiene_discrepancia,
            detalle_discrepancia: r.detalle_discrepancia,
        });
    }

    Ok(ConciliacionDetalleResponse {
        id: cab.id,
        sucursal_id: cab.sucursal_id,
        fecha_corte: cab.fecha_corte,
        origen_externo: cab.origen_externo,
        estado: cab.estado,
        generado_por: cab.generado_por,
        creado_en: cab.creado_en,
        total_lineas: lineas.len(),
        total_discrepancias,
        lineas,
    })
}

