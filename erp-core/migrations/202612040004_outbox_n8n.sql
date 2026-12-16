CREATE TYPE estado_outbox AS ENUM ('PENDIENTE', 'PROCESANDO', 'ENVIADO', 'FALLIDO');

CREATE TABLE outbox_eventos (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    topico VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    estado estado_outbox NOT NULL DEFAULT 'PENDIENTE',
    intentos INT NOT NULL DEFAULT 0,
    ultimo_error TEXT,
    siguiente_intento_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    creado_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    procesado_en TIMESTAMPTZ
);

CREATE INDEX idx_outbox_pendientes 
ON outbox_eventos (siguiente_intento_en) 
WHERE estado IN ('PENDIENTE', 'FALLIDO');
