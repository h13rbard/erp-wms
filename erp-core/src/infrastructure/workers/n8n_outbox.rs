// src/infrastructure/workers/n8n_outbox.rs
use chrono::{DateTime, Duration, Utc};
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use std::time::Duration as StdDuration;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct OutboxWorkerConfig {
    pub webhook_url: String,
    pub webhook_token: Option<String>,
    pub poll_interval_ms: u64,
    pub batch_size: i64,
    pub max_intentos: i32,
    pub request_timeout_secs: u64,
}

#[derive(Debug, FromRow)]
struct EventoOutboxRow {
    id: Uuid,
    topico: String,
    payload: Value,
    intentos: i32,
}

#[derive(Debug, Serialize)]
struct EnvelopeWebhook<'a> {
    evento_id: Uuid,
    topico: &'a str,
    intento: i32,
    payload: &'a Value,
}

/// Reclama un lote de eventos pendientes o fallidos listos para reintentar
/// usando `FOR UPDATE SKIP LOCKED` para concurrencia segura.
async fn reclamar_lote_eventos(
    pool: &PgPool,
    batch_size: i64,
    max_intentos: i32,
) -> Result<Vec<EventoOutboxRow>, sqlx::Error> {
    let mut tx = pool.begin().await?;

    let eventos = sqlx::query_as::<_, EventoOutboxRow>(
        r#"
        WITH seleccionados AS (
            SELECT id
            FROM outbox_eventos
            WHERE estado IN ('PENDIENTE'::estado_outbox, 'FALLIDO'::estado_outbox)
              AND siguiente_intento_en <= NOW()
              AND intentos < $2
            ORDER BY siguiente_intento_en ASC, creado_en ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_eventos AS o
        SET
            estado = 'PROCESANDO'::estado_outbox,
            intentos = o.intentos + 1
        FROM seleccionados AS s
        WHERE o.id = s.id
        RETURNING o.id, o.topico, o.payload, o.intentos
        "#,
    )
    .bind(batch_size)
    .bind(max_intentos)
    .fetch_all(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(eventos)
}

async fn marcar_procesado(pool: &PgPool, evento_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        UPDATE outbox_eventos
        SET
            estado = 'PROCESADO'::estado_outbox,
            procesado_en = NOW(),
            ultimo_error = NULL
        WHERE id = $1
        "#,
    )
    .bind(evento_id)
    .execute(pool)
    .await?;

    Ok(())
}

async fn marcar_fallido_o_muerto(
    pool: &PgPool,
    evento_id: Uuid,
    intentos: i32,
    max_intentos: i32,
    error_msg: &str,
) -> Result<(), sqlx::Error> {
    let truncado: String = error_msg.chars().take(1000).collect();

    if intentos >= max_intentos {
        sqlx::query(
            r#"
            UPDATE outbox_eventos
            SET
                estado = 'MUERTO'::estado_outbox,
                ultimo_error = $2
            WHERE id = $1
            "#,
        )
        .bind(evento_id)
        .bind(truncado)
        .execute(pool)
        .await?;
    } else {
        // Backoff exponencial simple acotado (5s, 10s, 20s, 40s... hasta 300s)
        let segundos = (5i64 * (1i64 << (intentos - 1).min(6))).min(300);
        let proximo_intento: DateTime<Utc> = Utc::now() + Duration::seconds(segundos);

        sqlx::query(
            r#"
            UPDATE outbox_eventos
            SET
                estado = 'FALLIDO'::estado_outbox,
                siguiente_intento_en = $2,
                ultimo_error = $3
            WHERE id = $1
            "#,
        )
        .bind(evento_id)
        .bind(proximo_intento)
        .bind(truncado)
        .execute(pool)
        .await?;
    }

    Ok(())
}

async fn enviar_a_n8n(
    http: &Client,
    cfg: &OutboxWorkerConfig,
    evento: &EventoOutboxRow,
) -> Result<(), String> {
    let body = EnvelopeWebhook {
        evento_id: evento.id,
        topico: &evento.topico,
        intento: evento.intentos,
        payload: &evento.payload,
    };

    let mut req = http
        .post(&cfg.webhook_url)
        .header("X-Event-Topic", &evento.topico)
        .header("X-Event-Id", evento.id.to_string())
        .json(&body);

    if let Some(token) = &cfg.webhook_token {
        if !token.is_empty() {
            req = req.bearer_auth(token);
        }
    }

    let resp = req
        .send()
        .await
        .map_err(|e| format!("Fallo de red hacia n8n: {e}"))?;

    let status = resp.status();
    if status.is_success() {
        Ok(())
    } else {
        let texto = resp.text().await.unwrap_or_default();
        Err(format!("n8n respondió HTTP {status}: {texto}"))
    }
}

async fn procesar_lote(pool: &PgPool, http: &Client, cfg: &OutboxWorkerConfig) {
    let eventos = match reclamar_lote_eventos(pool, cfg.batch_size, cfg.max_intentos).await {
        Ok(lista) => lista,
        Err(e) => {
            tracing::error!(error = %e, "Error al reclamar lote de outbox_eventos");
            return;
        }
    };

    for evento in eventos {
        match enviar_a_n8n(http, cfg, &evento).await {
            Ok(()) => {
                if let Err(e) = marcar_procesado(pool, evento.id).await {
                    tracing::error!(evento_id = %evento.id, error = %e, "Error marcando evento PROCESADO");
                } else {
                    tracing::info!(evento_id = %evento.id, topico = %evento.topico, "Evento outbox despachado a n8n");
                }
            }
            Err(motivo) => {
                tracing::warn!(
                    evento_id = %evento.id,
                    topico = %evento.topico,
                    intentos = evento.intentos,
                    motivo = %motivo,
                    "Fallo al enviar evento outbox a n8n"
                );
                if let Err(e) =
                    marcar_fallido_o_muerto(pool, evento.id, evento.intentos, cfg.max_intentos, &motivo)
                        .await
                {
                    tracing::error!(evento_id = %evento.id, error = %e, "Error actualizando fallo en outbox_eventos");
                }
            }
        }
    }
}

/// Bucle principal del worker con soporte para cancelación limpia (`CancellationToken`).
pub async fn correr_worker_outbox(
    pool: PgPool,
    cfg: OutboxWorkerConfig,
    cancel_token: CancellationToken,
) {
    let http = match Client::builder()
        .timeout(StdDuration::from_secs(cfg.request_timeout_secs))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "No se pudo inicializar cliente HTTP para n8n outbox");
            return;
        }
    };

    tracing::info!(
        webhook_url = %cfg.webhook_url,
        poll_interval_ms = cfg.poll_interval_ms,
        batch_size = cfg.batch_size,
        "Worker n8n_outbox iniciado"
    );

    let mut intervalo = tokio::time::interval(StdDuration::from_millis(cfg.poll_interval_ms));

    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                tracing::info!("Worker n8n_outbox detenido por señal de cancelación");
                break;
            }
            _ = intervalo.tick() => {
                procesar_lote(&pool, &http, &cfg).await;
            }
        }
    }

    // Pequeña pausa de cortesía para permitir que tareas en vuelo terminen cleanly
    sleep(StdDuration::from_millis(100)).await;
}
