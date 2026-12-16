use chrono::{DateTime, Duration, Utc};
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use sha2::Sha256;
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::HashMap;
use std::time::Duration as StdDuration;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

/// Configuración del worker de despacho Outbox -> n8n.
#[derive(Debug, Clone)]
pub struct OutboxWorkerConfig {
    /// URL base o webhook por defecto de n8n (ej. "http://127.0.0.1:5678/webhook/erp-outbox").
    pub default_webhook_url: String,
    /// Rutas específicas por tópico (opcional). Si el tópico no está en el mapa, usa `default_webhook_url`.
    pub topic_webhook_urls: HashMap<String, String>,
    /// Secreto compartido opcional para firmar el cuerpo JSON en el header `X-ERP-Signature-256`.
    pub webhook_secret: Option<String>,
    /// Cantidad máxima de eventos reclamados por ciclo.
    pub batch_size: i64,
    /// Máximo de intentos antes de dejar el evento en estado terminal `FALLIDO` sin nuevos reintentos.
    pub max_intentos: i32,
    /// Intervalo de sondeo cuando la cola está vacía.
    pub poll_interval: StdDuration,
    /// Tiempo máximo de espera por petición HTTP hacia n8n.
    pub request_timeout: StdDuration,
    /// Retraso base en segundos para el backoff exponencial (ej. 5s -> 5, 10, 20, 40, 80...).
    pub base_backoff_secs: i64,
    /// Tope máximo de espera entre reintentos en segundos (ej. 3600s = 1 hora).
    pub max_backoff_secs: i64,
}

impl OutboxWorkerConfig {
    /// Carga la configuración desde variables de entorno con valores seguros por defecto.
    pub fn from_env() -> Self {
        let default_webhook_url = std::env::var("N8N_OUTBOX_WEBHOOK_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:5678/webhook/erp-outbox".to_string());

        let webhook_secret = std::env::var("N8N_OUTBOX_WEBHOOK_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let batch_size = std::env::var("OUTBOX_BATCH_SIZE")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(25);

        let max_intentos = std::env::var("OUTBOX_MAX_INTENTOS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8);

        let poll_ms = std::env::var("OUTBOX_POLL_INTERVAL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2_000);

        let timeout_secs = std::env::var("OUTBOX_HTTP_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);

        // Permite enrutar tópicos específicos si se definen en entorno
        let mut topic_webhook_urls = HashMap::new();
        if let Ok(url) = std::env::var("N8N_WEBHOOK_CONCILIACION_ALERTA") {
            if !url.trim().is_empty() {
                topic_webhook_urls.insert("inventario.conciliacion.alerta".to_string(), url);
            }
        }
        if let Ok(url) = std::env::var("N8N_WEBHOOK_TRASPASO_ESTADO") {
            if !url.trim().is_empty() {
                topic_webhook_urls.insert("inventario.traspaso.estado".to_string(), url);
            }
        }

        Self {
            default_webhook_url,
            topic_webhook_urls,
            webhook_secret,
            batch_size,
            max_intentos,
            poll_interval: StdDuration::from_millis(poll_ms),
            request_timeout: StdDuration::from_secs(timeout_secs),
            base_backoff_secs: 5,
            max_backoff_secs: 3_600,
        }
    }

    fn resolve_url(&self, topico: &str) -> &str {
        self.topic_webhook_urls
            .get(topico)
            .map(String::as_str)
            .unwrap_or(self.default_webhook_url.as_str())
    }
}

#[derive(Debug, sqlx::FromRow)]
struct OutboxRow {
    id: Uuid,
    topico: String,
    payload: Value,
    intentos: i32,
    creado_en: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct WebhookEnvelope<'a> {
    event_id: Uuid,
    topico: &'a str,
    intento: i32,
    creado_en: DateTime<Utc>,
    enviado_en: DateTime<Utc>,
    payload: &'a Value,
}

/// Inicia el worker de Outbox en segundo plano con soporte de apagado limpio.
pub fn spawn_outbox_worker(
    pool: PgPool,
    config: OutboxWorkerConfig,
    shutdown_token: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = match Client::builder().timeout(config.request_timeout).build() {
            Ok(c) => c,
            Err(err) => {
                error!(?err, "No se pudo construir el cliente HTTP para OutboxWorker");
                return;
            }
        };

        info!(
            default_url = %config.default_webhook_url,
            batch_size = config.batch_size,
            max_intentos = config.max_intentos,
            "OutboxWorker iniciado y escuchando eventos"
        );

        loop {
            if shutdown_token.is_cancelled() {
                info!("Señal de apagado recibida; deteniendo OutboxWorker");
                break;
            }

            match procesar_lote(&pool, &client, &config).await {
                Ok(procesados) if procesados > 0 => continue,
                Ok(_) => {}
                Err(err) => {
                    error!(?err, "Error ejecutando ciclo de OutboxWorker");
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(config.poll_interval) => {}
                _ = shutdown_token.cancelled() => {
                    info!("Apagado limpio de OutboxWorker completado");
                    break;
                }
            }
        }
    })
}

        

/// Reclama un lote de eventos elegibles con `FOR UPDATE SKIP LOCKED`, los envía a n8n
/// y confirma su resultado dentro de la misma transacción para evitar entregas duplicadas
/// ante caída del worker o concurrencia multi-instancia.
async fn procesar_lote(
    pool: &PgPool,
    client: &Client,
    config: &OutboxWorkerConfig,
) -> Result<usize, sqlx::Error> {
    let mut tx: Transaction<'_, Postgres> = pool.begin().await?;

    let eventos = sqlx::query_as!(
        OutboxRow,
        r#"
        SELECT id, topico, payload, intentos, creado_en
        FROM outbox_eventos
        WHERE estado IN ('PENDIENTE'::public.estado_outbox, 'FALLIDO'::public.estado_outbox)
          AND intentos < $1
          AND siguiente_intento_en <= NOW()
        ORDER BY siguiente_intento_en ASC, creado_en ASC
        LIMIT $2
        FOR UPDATE SKIP LOCKED
        "#,
        config.max_intentos,
        config.batch_size
    )
    .fetch_all(&mut *tx)
    .await?;

    if eventos.is_empty() {
        tx.commit().await?;
        return Ok(0);
    }

    let total = eventos.len();

    for ev in eventos {
        let intento_actual = ev.intentos + 1;
        let url = config.resolve_url(&ev.topico);

        match enviar_a_n8n(client, url, config.webhook_secret.as_deref(), &ev, intento_actual).await {
            Ok(()) => {
                sqlx::query!(
                    r#"
                    UPDATE outbox_eventos
                    SET estado = 'PROCESANDO'::public.estado_outbox,
                        intentos = $1,
                        ultimo_error = NULL,
                        procesado_en = NOW()
                    WHERE id = $2
                    "#,
                    intento_actual,
                    ev.id
                )
                .execute(&mut *tx)
                .await?;

                info!(
                    event_id = %ev.id,
                    topico = %ev.topico,
                    intento = intento_actual,
                    "Evento Outbox entregado a n8n"
                );
            }
            Err(err_msg) => {
                let backoff_secs = calcular_backoff_exponencial(
                    intento_actual,
                    config.base_backoff_secs,
                    config.max_backoff_secs,
                );
                let siguiente_intento = Utc::now() + Duration::seconds(backoff_secs);

                sqlx::query!(
                    r#"
                    UPDATE outbox_eventos
                    SET estado = 'FALLIDO'::public.estado_outbox,
                        intentos = $1,
                        ultimo_error = $2,
                        siguiente_intento_en = $3
                    WHERE id = $4
                    "#,
                    intento_actual,
                    err_msg,
                    siguiente_intento,
                    ev.id
                )
                .execute(&mut *tx)
                .await?;

                if intento_actual >= config.max_intentos {
                    error!(
                        event_id = %ev.id,
                        topico = %ev.topico,
                        intentos = intento_actual,
                        error = %err_msg,
                        "Evento Outbox alcanzó el límite máximo de reintentos"
                    );
                } else {
                    warn!(
                        event_id = %ev.id,
                        topico = %ev.topico,
                        intento = intento_actual,
                        proximo_reintento_en_seg = backoff_secs,
                        error = %err_msg,
                        "Fallo al entregar evento Outbox; reprogramado con backoff exponencial"
                    );
                }
            }
        }
    }

    tx.commit().await?;
    Ok(total)
}

async fn enviar_a_n8n(
    client: &Client,
    url: &str,
    secret: Option<&str>,
    ev: &OutboxRow,
    intento: i32,
) -> Result<(), String> {
    let envelope = WebhookEnvelope {
        event_id: ev.id,
        topico: &ev.topico,
        intento,
        creado_en: ev.creado_en,
        enviado_en: Utc::now(),
        payload: &ev.payload,
    };

    let body_bytes = serde_json::to_vec(&envelope)
        .map_err(|e| format!("Error serializando envelope Outbox: {e}"))?;

    let mut req = client
        .post(url)
        .header("Content-Type", "application/json")
        .header("X-Event-Id", ev.id.to_string())
        .header("X-Event-Topic", &ev.topico)
        .header("X-Event-Attempt", intento.to_string());

    if let Some(sec) = secret {
        let mut mac = HmacSha256::new_from_slice(sec.as_bytes())
            .map_err(|e| format!("Error inicializando HMAC-SHA256: {e}"))?;
        mac.update(&body_bytes);
        let firma = hex::encode(mac.finalize().into_bytes());
        req = req.header("X-ERP-Signature-256", format!("sha256={firma}"));
    }

    let resp = req
        .body(body_bytes)
        .send()
        .await
        .map_err(|e| format!("Error de red enviando webhook a n8n ({url}): {e}"))?;

    let status = resp.status();
    if status.is_success() {
        Ok(())
    } else {
        let detalle = resp
            .text()
            .await
            .unwrap_or_else(|_| "<sin cuerpo de respuesta>".to_string());
        let detalle_corto: String = detalle.chars().take(500).collect();
        Err(format!("HTTP {} desde n8n: {}", status.as_u16(), detalle_corto))
    }
}

/// Calcula el retraso en segundos con backoff exponencial acotado y jitter determinista ligero:
/// intento 1 -> ~5s, intento 2 -> ~10s, intento 3 -> ~20s, intento 4 -> ~40s, etc.
fn calcular_backoff_exponencial(intento: i32, base_secs: i64, max_secs: i64) -> i64 {
    let exp = (intento.saturating_sub(1)).min(20) as u32;
    let factor = 1_i64.checked_shl(exp).unwrap_or(i64::MAX);
    let raw = base_secs.saturating_mul(factor).min(max_secs);

    // Jitter ligero (0% a +15%) usando subsegundos del reloj para evitar thundering herd
    let jitter_pct = (Utc::now().timestamp_subsec_millis() % 16) as i64;
    let jitter = (raw.saturating_mul(jitter_pct)) / 100;
    raw.saturating_add(jitter).min(max_secs)
}
