// src/config.rs
use std::env;
use std::fmt;
use std::net::SocketAddr;

#[derive(Debug)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Error de configuración: {}", self.0)
    }
}

impl std::error::Error for ConfigError {}

#[derive(Clone, Debug)]
pub struct AppConfig {
    pub database_url: String,
    pub max_db_connections: u32,
    pub bind_addr: SocketAddr,
    pub n8n_webhook_url: String,
    pub outbox_poll_interval_ms: u64,
    pub outbox_batch_size: i64,
}

impl AppConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let database_url = env::var("DATABASE_URL")
            .map_err(|_| ConfigError("Falta la variable de entorno DATABASE_URL".to_string()))?;

        let max_db_connections: u32 = env::var("MAX_DB_CONNECTIONS")
            .unwrap_or_else(|_| "10".to_string())
            .parse()
            .map_err(|e| ConfigError(format!("MAX_DB_CONNECTIONS inválido: {e}")))?;

        let bind_addr: SocketAddr = env::var("BIND_ADDR")
            .unwrap_or_else(|_| "127.0.0.1:3000".to_string())
            .parse()
            .map_err(|e| ConfigError(format!("BIND_ADDR inválido: {e}")))?;

        let n8n_webhook_url = env::var("N8N_WEBHOOK_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:5678/webhook/inventario-kardex".to_string());

        let outbox_poll_interval_ms: u64 = env::var("OUTBOX_POLL_INTERVAL_MS")
            .unwrap_or_else(|_| "1500".to_string())
            .parse()
            .map_err(|e| ConfigError(format!("OUTBOX_POLL_INTERVAL_MS inválido: {e}")))?;

        let outbox_batch_size: i64 = env::var("OUTBOX_BATCH_SIZE")
            .unwrap_or_else(|_| "20".to_string())
            .parse()
            .map_err(|e| ConfigError(format!("OUTBOX_BATCH_SIZE inválido: {e}")))?;

        Ok(Self {
            database_url,
            max_db_connections,
            bind_addr,
            n8n_webhook_url,
            outbox_poll_interval_ms,
            outbox_batch_size,
        })
    }
}
