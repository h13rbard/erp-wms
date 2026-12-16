use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ErrorDashboardSvc {
    #[error("Rango de fechas inválido: fecha_inicio ({0}) no puede ser mayor que fecha_fin ({1})")]
    RangoFechasInvalido(NaiveDate, NaiveDate),
    #[error("Error de base de datos en dashboard ejecutivo: {0}")]
    Db(#[from] sqlx::Error),
}

#[derive(Debug, Deserialize)]
pub struct DashboardKpisQuery {
    /// Filtro opcional por sucursal (None = consolida Almacén General + 4 sucursales)
    pub sucursal_id: Option<Uuid>,
    /// Inicio del periodo de ventas/mermas (por defecto: hace 30 días)
    pub fecha_inicio: Option<NaiveDate>,
    /// Fin del periodo de ventas/mermas (por defecto: hoy)
    pub fecha_fin: Option<NaiveDate>,
    /// Ventana de baja rotación: 15, 30 o 60 días (por defecto: 30)
    pub dias_sin_venta: Option<i32>,
    /// Horizonte máximo para semáforo de caducidades FEFO (por defecto: 90 días)
    pub dias_caducidad: Option<i32>,
}

// --- Bloque 1: Ingresos y Venta por Sucursal ---
#[derive(Debug, Serialize)]
pub struct VentaPorSucursalKpi {
    pub sucursal_id: Uuid,
    pub codigo_sucursal: String,
    pub nombre_sucursal: String,
    pub tickets_o_folios: i64,
    pub unidades_vendidas: Decimal,
    pub ingreso_estimado: Decimal,
    pub costo_vendido: Decimal,
    pub utilidad_bruta_estimada: Decimal,
    pub ticket_promedio: Decimal,
    pub participacion_porcentual: Decimal,
}

#[derive(Debug, Serialize)]
pub struct ResumenVentasKpi {
    pub ingreso_total_periodo: Decimal,
    pub utilidad_total_periodo: Decimal,
    pub total_tickets: i64,
    pub ticket_promedio_global: Decimal,
    pub por_sucursal: Vec<VentaPorSucursalKpi>,
}

// --- Bloque 2: Stock Valorizado y Alertas de Reabastecimiento ---
#[derive(Debug, Serialize)]
pub struct AlertaReabastecimientoDto {
    pub sucursal_id: Uuid,
    pub nombre_sucursal: String,
    pub producto_id: Uuid,
    pub sku: String,
    pub nombre_producto: String,
    pub stock_disponible: Decimal,
    pub stock_minimo: Decimal,
    pub deficit: Decimal,
}

#[derive(Debug, Serialize)]
pub struct ResumenStockKpi {
    pub unidades_totales_disponibles: Decimal,
    pub valor_inventario_costo: Decimal,
    pub total_skus_con_existencia: i64,
    pub total_alertas_minimo: usize,
    pub alertas_reabastecimiento: Vec<AlertaReabastecimientoDto>,
}

// --- Bloque 3: Top 10 Productos Más Vendidos ---
#[derive(Debug, Serialize)]
pub struct TopProductoVendidoDto {
    pub producto_id: Uuid,
    pub sku: String,
    pub nombre_producto: String,
    pub unidades_vendidas: Decimal,
    pub ingreso_estimado: Decimal,
    pub margen_estimado: Decimal,
}

// --- Bloque 4: Productos Sin Vender (Baja Rotación 15/30/60d) ---
#[derive(Debug, Serialize)]
pub struct ProductoBajaRotacionDto {
    pub sucursal_id: Uuid,
    pub nombre_sucursal: String,
    pub producto_id: Uuid,
    pub sku: String,
    pub nombre_producto: String,
    pub stock_inmovilizado: Decimal,
    pub valor_inmovilizado: Decimal,
    pub dias_sin_movimiento: i32,
    pub ultima_venta: Option<NaiveDate>,
}

// --- Bloque 5: Próximos a Vencer (Semáforo FEFO 30/60/90d) ---
#[derive(Debug, Serialize)]
pub struct PaqueteCaducidadFefoDto {
    pub package_uid: String,
    pub sucursal_id: Option<Uuid>,
    pub nombre_sucursal: String,
    pub producto_id: Uuid,
    pub sku: String,
    pub nombre_producto: String,
    pub batch_number: String,
    pub expiration_date: NaiveDate,
    pub dias_para_vencer: i32,
    pub semaforo: String,
    pub cantidad_disponible: Decimal,
    pub valor_en_riesgo: Decimal,
}

// --- Bloque 6: Control y Tendencia de Mermas (Waste) ---
#[derive(Debug, Serialize)]
pub struct MermaPorSucursalDto {
    pub sucursal_id: Uuid,
    pub nombre_sucursal: String,
    pub eventos_merma: i64,
    pub unidades_mermadas: Decimal,
    pub costo_perdido: Decimal,
}

#[derive(Debug, Serialize)]
pub struct ResumenMermasKpi {
    pub total_eventos_merma: i64,
    pub total_unidades_mermadas: Decimal,
    pub costo_total_perdido: Decimal,
    pub por_sucursal: Vec<MermaPorSucursalDto>,
}

#[derive(Debug, Serialize)]
pub struct DashboardEjecutivoResponse {
    pub generado_en: DateTime<Utc>,
    pub filtro_sucursal_id: Option<Uuid>,
    pub fecha_inicio: NaiveDate,
    pub fecha_fin: NaiveDate,
    pub dias_sin_venta_evaluados: i32,
    pub dias_caducidad_evaluados: i32,
    pub ventas: ResumenVentasKpi,
    pub inventario: ResumenStockKpi,
    pub top_10_mas_vendidos: Vec<TopProductoVendidoDto>,
    pub baja_rotacion: Vec<ProductoBajaRotacionDto>,
    pub proximos_a_vencer_fefo: Vec<PaqueteCaducidadFefoDto>,
    pub mermas: ResumenMermasKpi,
}

pub async fn obtener_dashboard_ejecutivo(
    pool: &PgPool,
    query: DashboardKpisQuery,
) -> Result<DashboardEjecutivoResponse, ErrorDashboardSvc> {
    let hoy = Utc::now().date_naive();
    let fecha_fin = query.fecha_fin.unwrap_or(hoy);
    let fecha_inicio = query
        .fecha_inicio
        .unwrap_or_else(|| fecha_fin - chrono::Days::new(30));

    if fecha_inicio > fecha_fin {
        return Err(ErrorDashboardSvc::RangoFechasInvalido(
            fecha_inicio,
            fecha_fin,
        ));
    }

    let dias_sin_venta = query.dias_sin_venta.unwrap_or(30).max(1);
    let dias_caducidad = query.dias_caducidad.unwrap_or(90).max(1);
    let cien = Decimal::from(100);

    // ========================================================================
    // 1. INGRESOS DIARIOS Y VENTA POR SUCURSAL
    // ========================================================================
    let ventas_rows = sqlx::query!(
        r#"
        SELECT
            s.id AS sucursal_id,
            s.codigo AS codigo_sucursal,
            s.nombre AS nombre_sucursal,
            COUNT(DISTINCT km.referencia_documento) AS "tickets!",
            COALESCE(SUM(km.cantidad), 0) AS "unidades!",
            COALESCE(SUM(km.cantidad * p.precio_venta), 0) AS "ingreso_est!",
            COALESCE(SUM(km.cantidad * km.costo_unitario), 0) AS "costo_est!"
        FROM public.sucursales s
        LEFT JOIN public.almacenes a
            ON a.sucursal_id = s.id OR (s.id = '11111111-1111-1111-1111-111111111111' AND a.id = s.id)
        LEFT JOIN public.kardex_movimientos km
            ON km.almacen_id = a.id
           AND km.tipo::text IN ('VENTA', 'SALIDA_VENTA')
           AND (km.creado_en AT TIME ZONE 'UTC')::date BETWEEN $1 AND $2
        LEFT JOIN public.productos p
            ON p.id = km.producto_id
        WHERE s.activa = TRUE
          AND ($3::uuid IS NULL OR s.id = $3)
        GROUP BY s.id, s.codigo, s.nombre
        ORDER BY "ingreso_est!" DESC, s.codigo ASC
        "#,
        fecha_inicio,
        fecha_fin,
        query.sucursal_id
    )
    .fetch_all(pool)
    .await?;

    let mut ingreso_total_periodo = Decimal::ZERO;
    let mut utilidad_total_periodo = Decimal::ZERO;
    let mut total_tickets = 0i64;

    for r in &ventas_rows {
        ingreso_total_periodo += r.ingreso_est;
        utilidad_total_periodo += r.ingreso_est - r.costo_est;
        total_tickets += r.tickets;
    }

    let mut por_sucursal = Vec::with_capacity(ventas_rows.len());
    for r in ventas_rows {
        let utilidad = r.ingreso_est - r.costo_est;
        let ticket_prom = if r.tickets > 0 {
            (r.ingreso_est / Decimal::from(r.tickets)).round_dp(2)
        } else {
            Decimal::ZERO
        };
        let participacion = if ingreso_total_periodo > Decimal::ZERO {
            ((r.ingreso_est * cien) / ingreso_total_periodo).round_dp(2)
        } else {
            Decimal::ZERO
        };

        por_sucursal.push(VentaPorSucursalKpi {
            sucursal_id: r.sucursal_id,
            codigo_sucursal: r.codigo_sucursal,
            nombre_sucursal: r.nombre_sucursal,
            tickets_o_folios: r.tickets,
            unidades_vendidas: r.unidades.round_dp(4),
            ingreso_estimado: r.ingreso_est.round_dp(2),
            costo_vendido: r.costo_est.round_dp(2),
            utilidad_bruta_estimada: utilidad.round_dp(2),
            ticket_promedio: ticket_prom,
            participacion_porcentual: participacion,
        });
    }

    let ticket_promedio_global = if total_tickets > 0 {
        (ingreso_total_periodo / Decimal::from(total_tickets)).round_dp(2)
    } else {
        Decimal::ZERO
    };

    // ========================================================================
    // 2. STOCK VALORIZADO EN TIEMPO REAL Y ALERTAS DE MÍNIMO
    // ========================================================================
    let stock_totales = sqlx::query!(
        r#"
        SELECT
            COALESCE(SUM(ea.cantidad_disponible), 0) AS "unidades!",
            COALESCE(SUM(ea.cantidad_disponible * ea.costo_promedio_ponderado), 0) AS "valor!",
            COUNT(DISTINCT ea.producto_id) FILTER (WHERE ea.cantidad_disponible > 0) AS "skus!"
        FROM public.existencias_actuales ea
        INNER JOIN public.almacenes a ON a.id = ea.almacen_id
        WHERE ($1::uuid IS NULL OR COALESCE(a.sucursal_id, a.id) = $1)
        "#,
        query.sucursal_id
    )
    .fetch_one(pool)
    .await?;

    let alertas_rows = sqlx::query!(
        r#"
        SELECT
            COALESCE(a.sucursal_id, a.id) AS "sucursal_id!",
            COALESCE(s.nombre, a.nombre) AS "nombre_sucursal!",
            p.id AS producto_id,
            p.sku,
            p.nombre AS nombre_producto,
            ea.cantidad_disponible,
            p.minimo
        FROM public.existencias_actuales ea
        INNER JOIN public.almacenes a ON a.id = ea.almacen_id
        LEFT JOIN public.sucursales s ON s.id = COALESCE(a.sucursal_id, a.id)
        INNER JOIN public.productos p ON p.id = ea.producto_id
        WHERE p.activo = TRUE
          AND p.baja = FALSE
          AND p.es_inventariable = TRUE
          AND p.minimo > 0
          AND ea.cantidad_disponible <= p.minimo
          AND ($1::uuid IS NULL OR COALESCE(a.sucursal_id, a.id) = $1)
        ORDER BY (p.minimo - ea.cantidad_disponible) DESC, p.sku ASC
        LIMIT 50
        "#,
        query.sucursal_id
    )
    .fetch_all(pool)
    .await?;

    let alertas_reabastecimiento: Vec<AlertaReabastecimientoDto> = alertas_rows
        .into_iter()
        .map(|r| AlertaReabastecimientoDto {
            sucursal_id: r.sucursal_id,
            nombre_sucursal: r.nombre_sucursal,
            producto_id: r.producto_id,
            sku: r.sku,
            nombre_producto: r.nombre_producto,
            stock_disponible: r.cantidad_disponible,
            stock_minimo: r.minimo,
            deficit: (r.minimo - r.cantidad_disponible).max(Decimal::ZERO),
        })
        .collect();

    // ========================================================================
    // 3. TOP 10 PRODUCTOS MÁS VENDIDOS
    // ========================================================================
    let top_rows = sqlx::query!(
        r#"
        SELECT
            p.id AS producto_id,
            p.sku,
            p.nombre AS nombre_producto,
            COALESCE(SUM(km.cantidad), 0) AS "unidades!",
            COALESCE(SUM(km.cantidad * p.precio_venta), 0) AS "ingreso!",
            COALESCE(SUM(km.cantidad * (p.precio_venta - km.costo_unitario)), 0) AS "margen!"
        FROM public.kardex_movimientos km
        INNER JOIN public.almacenes a ON a.id = km.almacen_id
        INNER JOIN public.productos p ON p.id = km.producto_id
        WHERE km.tipo::text IN ('VENTA', 'SALIDA_VENTA')
          AND (km.creado_en AT TIME ZONE 'UTC')::date BETWEEN $1 AND $2
          AND ($3::uuid IS NULL OR COALESCE(a.sucursal_id, a.id) = $3)
        GROUP BY p.id, p.sku, p.nombre
        ORDER BY "unidades!" DESC, "margen!" DESC
        LIMIT 10
        "#,
        fecha_inicio,
        fecha_fin,
        query.sucursal_id
    )
    .fetch_all(pool)
    .await?;

    let top_10_mas_vendidos: Vec<TopProductoVendidoDto> = top_rows
        .into_iter()
        .map(|r| TopProductoVendidoDto {
            producto_id: r.producto_id,
            sku: r.sku,
            nombre_producto: r.nombre_producto,
            unidades_vendidas: r.unidades.round_dp(4),
            ingreso_estimado: r.ingreso.round_dp(2),
            margen_estimado: r.margen.round_dp(2),
        })
        .collect();

    // ========================================================================
    // 4. PRODUCTOS SIN VENDER (BAJA ROTACIÓN 15 / 30 / 60 DÍAS)
    // ========================================================================
    let baja_rot_rows = sqlx::query!(
        r#"
        SELECT
            COALESCE(a.sucursal_id, a.id) AS "sucursal_id!",
            COALESCE(s.nombre, a.nombre) AS "nombre_sucursal!",
            p.id AS producto_id,
            p.sku,
            p.nombre AS nombre_producto,
            ea.cantidad_disponible,
            (ea.cantidad_disponible * ea.costo_promedio_ponderado) AS "valor_inmovilizado!",
            MAX((km.creado_en AT TIME ZONE 'UTC')::date) AS ultima_venta
        FROM public.existencias_actuales ea
        INNER JOIN public.almacenes a ON a.id = ea.almacen_id
        LEFT JOIN public.sucursales s ON s.id = COALESCE(a.sucursal_id, a.id)
        INNER JOIN public.productos p ON p.id = ea.producto_id
        LEFT JOIN public.kardex_movimientos km
            ON km.almacen_id = ea.almacen_id
           AND km.producto_id = ea.producto_id
           AND km.tipo::text IN ('VENTA', 'SALIDA_VENTA')
        WHERE ea.cantidad_disponible > 0
          AND p.activo = TRUE
          AND p.baja = FALSE
          AND ($1::uuid IS NULL OR COALESCE(a.sucursal_id, a.id) = $1)
        GROUP BY COALESCE(a.sucursal_id, a.id), COALESCE(s.nombre, a.nombre),
                 p.id, p.sku, p.nombre, ea.cantidad_disponible, ea.costo_promedio_ponderado
        HAVING MAX((km.creado_en AT TIME ZONE 'UTC')::date) IS NULL
            OR (CURRENT_DATE - MAX((km.creado_en AT TIME ZONE 'UTC')::date)) >= $2
        ORDER BY "valor_inmovilizado!" DESC
        LIMIT 50
        "#,
        query.sucursal_id,
        dias_sin_venta
    )
    .fetch_all(pool)
    .await?;

    let baja_rotacion: Vec<ProductoBajaRotacionDto> = baja_rot_rows
        .into_iter()
        .map(|r| {
            let dias = match r.ultima_venta {
                Some(uv) => (hoy - uv).num_days().max(0) as i32,
                None => dias_sin_venta,
            };
            ProductoBajaRotacionDto {
                sucursal_id: r.sucursal_id,
                nombre_sucursal: r.nombre_sucursal,
                producto_id: r.producto_id,
                sku: r.sku,
                nombre_producto: r.nombre_producto,
                stock_inmovilizado: r.cantidad_disponible,
                valor_inmovilizado: r.valor_inmovilizado.round_dp(2),
                dias_sin_movimiento: dias,
                ultima_venta: r.ultima_venta,
            }
        })
        .collect();

    // ========================================================================
    // 5. PRÓXIMOS A VENCER (SEMÁFORO FEFO 30 / 60 / 90 DÍAS)
    // ========================================================================
    let fefo_rows = sqlx::query!(
        r#"
        SELECT
            pi.package_uid,
            pi.sucursal_actual_id,
            COALESCE(s.nombre, 'En Tránsito / Sin Asignar') AS "nombre_sucursal!",
            p.id AS producto_id,
            p.sku,
            p.nombre AS nombre_producto,
            pi.batch_number,
            pi.expiration_date AS "expiration_date!",
            (pi.expiration_date - CURRENT_DATE) AS "dias_para_vencer!",
            pi.cantidad_actual,
            (pi.cantidad_actual * pi.costo_unitario) AS "valor_riesgo!"
        FROM public.paquetes_inventario pi
        INNER JOIN public.productos p ON p.id = pi.producto_id
        LEFT JOIN public.sucursales s ON s.id = pi.sucursal_actual_id
        WHERE pi.estado = 'DISPONIBLE'
          AND pi.cantidad_actual > 0
          AND pi.expiration_date IS NOT NULL
          AND (pi.expiration_date - CURRENT_DATE) <= $1
          AND ($2::uuid IS NULL OR pi.sucursal_actual_id = $2)
        ORDER BY pi.expiration_date ASC, pi.cantidad_actual DESC
        LIMIT 50
        "#,
        dias_caducidad,
        query.sucursal_id
    )
    .fetch_all(pool)
    .await?;

    let proximos_a_vencer_fefo: Vec<PaqueteCaducidadFefoDto> = fefo_rows
        .into_iter()
        .map(|r| {
            let semaforo = if r.dias_para_vencer < 0 {
                "VENCIDO"
            } else if r.dias_para_vencer <= 30 {
                "CRITICO_30D"
            } else if r.dias_para_vencer <= 60 {
                "PREVENTIVO_60D"
            } else {
                "VIGILANCIA_90D"
            };
            PaqueteCaducidadFefoDto {
                package_uid: r.package_uid,
                sucursal_id: r.sucursal_actual_id,
                nombre_sucursal: r.nombre_sucursal,
                producto_id: r.producto_id,
                sku: r.sku,
                nombre_producto: r.nombre_producto,
                batch_number: r.batch_number,
                expiration_date: r.expiration_date,
                dias_para_vencer: r.dias_para_vencer,
                semaforo: semaforo.to_string(),
                cantidad_disponible: r.cantidad_actual,
                valor_en_riesgo: r.valor_riesgo.round_dp(2),
            }
        })
        .collect();

    // ========================================================================
    // 6. CONTROL Y TENDENCIA DE MERMAS (WASTE)
    // ========================================================================
    let mermas_rows = sqlx::query!(
        r#"
        SELECT
            COALESCE(a.sucursal_id, a.id) AS "sucursal_id!",
            COALESCE(s.nombre, a.nombre) AS "nombre_sucursal!",
            COUNT(km.id) AS "eventos!",
            COALESCE(SUM(km.cantidad), 0) AS "unidades!",
            COALESCE(SUM(km.cantidad * km.costo_unitario), 0) AS "costo_perdido!"
        FROM public.kardex_movimientos km
        INNER JOIN public.almacenes a ON a.id = km.almacen_id
        LEFT JOIN public.sucursales s ON s.id = COALESCE(a.sucursal_id, a.id)
        WHERE (km.tipo::text = 'MERMA' OR (km.tipo::text = 'AJUSTE_NEGATIVO' AND km.notas LIKE '[WASTE]%'))
          AND (km.creado_en AT TIME ZONE 'UTC')::date BETWEEN $1 AND $2
          AND ($3::uuid IS NULL OR COALESCE(a.sucursal_id, a.id) = $3)
        GROUP BY COALESCE(a.sucursal_id, a.id), COALESCE(s.nombre, a.nombre)
        ORDER BY "costo_perdido!" DESC
        "#,
        fecha_inicio,
        fecha_fin,
        query.sucursal_id
    )
    .fetch_all(pool)
    .await?;

    let mut total_eventos_merma = 0i64;
    let mut total_unidades_mermadas = Decimal::ZERO;
    let mut costo_total_perdido = Decimal::ZERO;
    let mut mermas_por_sucursal = Vec::with_capacity(mermas_rows.len());

    for r in mermas_rows {
        total_eventos_merma += r.eventos;
        total_unidades_mermadas += r.unidades;
        costo_total_perdido += r.costo_perdido;

        mermas_por_sucursal.push(MermaPorSucursalDto {
            sucursal_id: r.sucursal_id,
            nombre_sucursal: r.nombre_sucursal,
            eventos_merma: r.eventos,
            unidades_mermadas: r.unidades.round_dp(4),
            costo_perdido: r.costo_perdido.round_dp(2),
        });
    }

    Ok(DashboardEjecutivoResponse {
        generado_en: Utc::now(),
        filtro_sucursal_id: query.sucursal_id,
        fecha_inicio,
        fecha_fin,
        dias_sin_venta_evaluados: dias_sin_venta,
        dias_caducidad_evaluados: dias_caducidad,
        ventas: ResumenVentasKpi {
            ingreso_total_periodo: ingreso_total_periodo.round_dp(2),
            utilidad_total_periodo: utilidad_total_periodo.round_dp(2),
            total_tickets,
            ticket_promedio_global,
            por_sucursal,
        },
        inventario: ResumenStockKpi {
            unidades_totales_disponibles: stock_totales.unidades.round_dp(4),
            valor_inventario_costo: stock_totales.valor.round_dp(2),
            total_skus_con_existencia: stock_totales.skus,
            total_alertas_minimo: alertas_reabastecimiento.len(),
            alertas_reabastecimiento,
        },
        top_10_mas_vendidos,
        baja_rotacion,
        proximos_a_vencer_fefo,
        mermas: ResumenMermasKpi {
            total_eventos_merma,
            total_unidades_mermadas: total_unidades_mermadas.round_dp(4),
            costo_total_perdido: costo_total_perdido.round_dp(2),
            por_sucursal: mermas_por_sucursal,
        },
    })
}
