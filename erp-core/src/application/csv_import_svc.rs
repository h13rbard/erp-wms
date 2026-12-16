use crate::application::conciliacion_svc::{
    ejecutar_conciliacion_con_metrc, EjecutarConciliacionMetrcRequest,
    EjecutarConciliacionTresViasResponse, ErrorConciliacionSvc, RegistroMetrcNativoInput,
};
use crate::application::pos_import_svc::{
    importar_ventas_pos_diarias, ErrorPosImportSvc, ImportarVentasPosRequest,
    ImportarVentasPosResponse, LineaVentaPosInput, TicketVentaPosInput,
};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ErrorCsvImportSvc {
    #[error("El archivo CSV está vacío o no contiene filas de datos")]
    CsvVacio,
    #[error("Columna obligatoria faltante en encabezado CSV: '{0}'")]
    ColumnaFaltante(&'static str),
    #[error("Error de formato en fila {fila} (columna '{columna}'): {detalle}")]
    FormatoFilaInvalido {
        fila: usize,
        columna: &'static str,
        detalle: String,
    },
    #[error(transparent)]
    Pos(#[from] ErrorPosImportSvc),
    #[error(transparent)]
    Conciliacion(#[from] ErrorConciliacionSvc),
}

// ============================================================================
// 1. PARSER CSV DE VENTAS DIARIAS POS -> `importar_ventas_pos_diarias`
// ============================================================================

#[derive(Debug)]
pub struct ImportarVentasPosCsvParams {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    pub sistema_pos: String,
    pub ignorar_tickets_duplicados: bool,
}

/// Columnas soportadas (case-insensitive):
/// - ticket_id | ticket | folio | receipt_id (obligatoria)
/// - sku | item_sku | codigo (obligatoria si no viene producto_id)
/// - producto_id (opcional)
/// - package_uid | label | rfid | uid (opcional)
/// - batch_number | lote (opcional)
/// - cantidad | quantity | qty (obligatoria)
/// - precio_unitario | price | unit_price (opcional)
pub async fn importar_ventas_pos_desde_csv(
    pool: &PgPool,
    params: ImportarVentasPosCsvParams,
    csv_contenido: &str,
) -> Result<ImportarVentasPosResponse, ErrorCsvImportSvc> {
    let filas = parsear_tabla_csv(csv_contenido)?;
    if filas.len() < 2 {
        return Err(ErrorCsvImportSvc::CsvVacio);
    }

    let headers = mapear_headers(&filas[0]);

    let idx_ticket = buscar_columna(&headers, &["ticket_id", "ticket", "folio", "receipt_id"])
        .ok_or(ErrorCsvImportSvc::ColumnaFaltante("ticket_id"))?;
    let idx_cantidad = buscar_columna(&headers, &["cantidad", "quantity", "qty"])
        .ok_or(ErrorCsvImportSvc::ColumnaFaltante("cantidad"))?;

    let idx_sku = buscar_columna(&headers, &["sku", "item_sku", "codigo"]);
    let idx_prod_id = buscar_columna(&headers, &["producto_id"]);
    if idx_sku.is_none() && idx_prod_id.is_none() {
        return Err(ErrorCsvImportSvc::ColumnaFaltante("sku o producto_id"));
    }

    let idx_uid = buscar_columna(&headers, &["package_uid", "label", "rfid", "uid"]);
    let idx_lote = buscar_columna(&headers, &["batch_number", "lote"]);
    let idx_precio = buscar_columna(&headers, &["precio_unitario", "price", "unit_price"]);

    let mut tickets_agrupados: BTreeMap<String, Vec<LineaVentaPosInput>> = BTreeMap::new();

    for (i, row) in filas.iter().enumerate().skip(1) {
        if row.iter().all(|c| c.trim().is_empty()) {
            continue;
        }
        let num_fila = i + 1;

        let ticket_id = obtener_celda(row, idx_ticket).trim().to_string();
        if ticket_id.is_empty() {
            return Err(ErrorCsvImportSvc::FormatoFilaInvalido {
                fila: num_fila,
                columna: "ticket_id",
                detalle: "El identificador de ticket no puede estar vacío".to_string(),
            });
        }

        let cant_raw = obtener_celda(row, idx_cantidad).trim().replace(',', "");
        let cantidad = Decimal::from_str(&cant_raw).map_err(|_| {
            ErrorCsvImportSvc::FormatoFilaInvalido {
                fila: num_fila,
                columna: "cantidad",
                detalle: format!("Valor numérico inválido: '{cant_raw}'"),
            }
        })?;

        let producto_id = match idx_prod_id {
            Some(idx) => {
                let raw = obtener_celda(row, idx).trim();
                if raw.is_empty() {
                    None
                } else {
                    Some(Uuid::parse_str(raw).map_err(|_| {
                        ErrorCsvImportSvc::FormatoFilaInvalido {
                            fila: num_fila,
                            columna: "producto_id",
                            detalle: format!("UUID inválido: '{raw}'"),
                        }
                    })?)
                }
            }
            None => None,
        };

        let sku = idx_sku
            .map(|idx| obtener_celda(row, idx).trim().to_string())
            .filter(|s| !s.is_empty());

        let package_uid = idx_uid
            .map(|idx| obtener_celda(row, idx).trim().to_uppercase())
            .filter(|s| !s.is_empty());

        let batch_number = idx_lote
            .map(|idx| obtener_celda(row, idx).trim().to_string())
            .filter(|s| !s.is_empty());

        let precio_unitario = match idx_precio {
            Some(idx) => {
                let raw = obtener_celda(row, idx)
                    .trim()
                    .trim_start_matches('$')
                    .replace(',', "");
                if raw.is_empty() {
                    None
                } else {
                    Some(Decimal::from_str(&raw).map_err(|_| {
                        ErrorCsvImportSvc::FormatoFilaInvalido {
                            fila: num_fila,
                            columna: "precio_unitario",
                            detalle: format!("Precio inválido: '{raw}'"),
                        }
                    })?)
                }
            }
            None => None,
        };

        tickets_agrupados
            .entry(ticket_id)
            .or_default()
            .push(LineaVentaPosInput {
                producto_id,
                sku,
                package_uid,
                batch_number,
                cantidad,
                precio_unitario,
            });
    }

    if tickets_agrupados.is_empty() {
        return Err(ErrorCsvImportSvc::CsvVacio);
    }

    let tickets: Vec<TicketVentaPosInput> = tickets_agrupados
        .into_iter()
        .map(|(ticket_id, lineas)| TicketVentaPosInput {
            ticket_id,
            fecha_venta: None,
            lineas,
        })
        .collect();

    let resp = importar_ventas_pos_diarias(
        pool,
        ImportarVentasPosRequest {
            sucursal_id: params.sucursal_id,
            fecha_corte: params.fecha_corte,
            usuario_id: params.usuario_id,
            sistema_pos: params.sistema_pos,
            ignorar_tickets_duplicados: params.ignorar_tickets_duplicados,
            tickets,
        },
    )
    .await?;

    Ok(resp)
}

// ============================================================================
// 2. PARSER CSV OFICIAL DE METRC -> `ejecutar_conciliacion_con_metrc`
// ============================================================================

#[derive(Debug)]
pub struct ConciliacionMetrcCsvParams {
    pub sucursal_id: Uuid,
    pub fecha_corte: NaiveDate,
    pub usuario_id: Uuid,
    pub importar_conteo_rafaga_del_dia: bool,
}

/// Columnas soportadas del export oficial de Paquetes Activos de Metrc:
/// - label | package_uid | tag | package_label (obligatoria)
/// - quantity | cantidad | qty (obligatoria)
/// - item_sku | sku | item_name (opcional, para mapear si el paquete aún no existe)
/// - production_batch_number | batch_number | lote | source_harvest_names (opcional)
pub async fn ejecutar_conciliacion_metrc_desde_csv(
    pool: &PgPool,
    params: ConciliacionMetrcCsvParams,
    csv_contenido: &str,
) -> Result<EjecutarConciliacionTresViasResponse, ErrorCsvImportSvc> {
    let filas = parsear_tabla_csv(csv_contenido)?;
    if filas.len() < 2 {
        return Err(ErrorCsvImportSvc::CsvVacio);
    }

    let headers = mapear_headers(&filas[0]);

    let idx_label = buscar_columna(
        &headers,
        &["label", "package_uid", "tag", "package_label", "uid"],
    )
    .ok_or(ErrorCsvImportSvc::ColumnaFaltante("label / package_uid"))?;

    let idx_qty = buscar_columna(&headers, &["quantity", "cantidad", "qty"])
        .ok_or(ErrorCsvImportSvc::ColumnaFaltante("quantity / cantidad"))?;

    let idx_sku = buscar_columna(&headers, &["item_sku", "sku"]);
    let idx_batch = buscar_columna(
        &headers,
        &["production_batch_number", "batch_number", "lote"],
    );

    let mut paquetes_metrc = Vec::new();

    for (i, row) in filas.iter().enumerate().skip(1) {
        if row.iter().all(|c| c.trim().is_empty()) {
            continue;
        }
        let num_fila = i + 1;

        let label = obtener_celda(row, idx_label).trim().to_uppercase();
        if label.is_empty() {
            return Err(ErrorCsvImportSvc::FormatoFilaInvalido {
                fila: num_fila,
                columna: "label",
                detalle: "La etiqueta RFID / package_uid está vacía".to_string(),
            });
        }

        let qty_raw = obtener_celda(row, idx_qty).trim().replace(',', "");
        let quantity = Decimal::from_str(&qty_raw).map_err(|_| {
            ErrorCsvImportSvc::FormatoFilaInvalido {
                fila: num_fila,
                columna: "quantity",
                detalle: format!("Cantidad inválida en Metrc: '{qty_raw}'"),
            }
        })?;

        let item_sku = idx_sku
            .map(|idx| obtener_celda(row, idx).trim().to_string())
            .filter(|s| !s.is_empty());

        let production_batch_number = idx_batch
            .map(|idx| obtener_celda(row, idx).trim().to_string())
            .filter(|s| !s.is_empty());

        paquetes_metrc.push(RegistroMetrcNativoInput {
            label,
            item_sku,
            producto_id: None,
            production_batch_number,
            quantity,
        });
    }

    if paquetes_metrc.is_empty() {
        return Err(ErrorCsvImportSvc::CsvVacio);
    }

    let resp = ejecutar_conciliacion_con_metrc(
        pool,
        EjecutarConciliacionMetrcRequest {
            sucursal_id: params.sucursal_id,
            fecha_corte: params.fecha_corte,
            usuario_id: params.usuario_id,
            importar_conteo_rafaga_del_dia: params.importar_conteo_rafaga_del_dia,
            conteo_fisico_adicional: Vec::new(),
            paquetes_metrc,
        },
    )
    .await?;

    Ok(resp)
}

// ============================================================================
// PARSER RFC-4180 LIGERO (SOPORTA COMILLAS, COMAS INTERNAS Y BOM UTF-8)
// ============================================================================

fn parsear_tabla_csv(input: &str) -> Result<Vec<Vec<String>>, ErrorCsvImportSvc> {
    let limpio = input.trim_start_matches('\u{feff}');
    if limpio.trim().is_empty() {
        return Err(ErrorCsvImportSvc::CsvVacio);
    }

    let mut filas: Vec<Vec<String>> = Vec::new();
    let mut fila_actual: Vec<String> = Vec::new();
    let mut campo_actual = String::new();
    let mut en_comillas = false;
    let mut chars = limpio.chars().peekable();

    while let Some(c) = chars.next() {
        if en_comillas {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    campo_actual.push('"');
                    chars.next();
                } else {
                    en_comillas = false;
                }
            } else {
                campo_actual.push(c);
            }
        } else {
            match c {
                '"' => en_comillas = true,
                ',' | ';' => {
                    fila_actual.push(std::mem::take(&mut campo_actual));
                }
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    fila_actual.push(std::mem::take(&mut campo_actual));
                    filas.push(std::mem::take(&mut fila_actual));
                }
                '\n' => {
                    fila_actual.push(std::mem::take(&mut campo_actual));
                    filas.push(std::mem::take(&mut fila_actual));
                }
                _ => campo_actual.push(c),
            }
        }
    }

    if !campo_actual.is_empty() || !fila_actual.is_empty() {
        fila_actual.push(campo_actual);
        filas.push(fila_actual);
    }

    Ok(filas)
}

fn mapear_headers(header_row: &[String]) -> HashMap<String, usize> {
    let mut map = HashMap::new();
    for (idx, col) in header_row.iter().enumerate() {
        let norm = col
            .trim()
            .to_lowercase()
            .replace(' ', "_")
            .replace('-', "_");
        map.insert(norm, idx);
    }
    map
}

fn buscar_columna(headers: &HashMap<String, usize>, alias: &[&str]) -> Option<usize> {
    for nombre in alias {
        if let Some(&idx) = headers.get(*nombre) {
            return Some(idx);
        }
    }
    None
}

fn obtener_celda(row: &[String], idx: usize) -> &str {
    row.get(idx).map(String::as_str).unwrap_or("")
}
