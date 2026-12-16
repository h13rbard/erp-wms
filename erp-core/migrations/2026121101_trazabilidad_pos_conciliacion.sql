-- 1. Catálogo de sucursales (Almacén General + tiendas)
CREATE TABLE IF NOT EXISTS sucursales (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    codigo          VARCHAR(32) NOT NULL UNIQUE,
    nombre          VARCHAR(120) NOT NULL,
    es_almacen_central BOOLEAN NOT NULL DEFAULT FALSE,
    activa          BOOLEAN NOT NULL DEFAULT TRUE,
    creado_en       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Tabla maestra de paquetes / etiquetas rastreables (RFID / barcode / UID)
CREATE TABLE IF NOT EXISTS paquetes_inventario (
    package_uid         VARCHAR(24) PRIMARY KEY,
    producto_id         UUID NOT NULL,
    batch_number        VARCHAR(64) NOT NULL,
    expiration_date     DATE NULL,
    sucursal_actual_id  UUID NULL REFERENCES sucursales(id),
    estado              VARCHAR(24) NOT NULL DEFAULT 'DISPONIBLE'
                        CHECK (estado IN ('DISPONIBLE', 'EN_TRANSITO', 'VENDIDO', 'MERMA', 'BLOQUEADO')),
    cantidad_actual     NUMERIC(14,4) NOT NULL DEFAULT 0
                        CHECK (cantidad_actual >= 0),
    costo_unitario      NUMERIC(14,4) NOT NULL DEFAULT 0
                        CHECK (costo_unitario >= 0),
    creado_en           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    actualizado_en      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_paquetes_producto_sucursal
    ON paquetes_inventario (producto_id, sucursal_actual_id, estado);

CREATE INDEX IF NOT EXISTS idx_paquetes_lote_caducidad
    ON paquetes_inventario (batch_number, expiration_date);

-- 3. Extensión de kardex_movimientos para trazabilidad opcional por paquete/lote
ALTER TABLE kardex_movimientos
    ADD COLUMN IF NOT EXISTS package_uid     VARCHAR(24) NULL REFERENCES paquetes_inventario(package_uid),
    ADD COLUMN IF NOT EXISTS batch_number    VARCHAR(64) NULL,
    ADD COLUMN IF NOT EXISTS expiration_date DATE NULL;

CREATE INDEX IF NOT EXISTS idx_kardex_package_uid
    ON kardex_movimientos (package_uid)
    WHERE package_uid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_kardex_batch_number
    ON kardex_movimientos (batch_number)
    WHERE batch_number IS NOT NULL;

-- 4. Traspasos multi-sucursal (IN_TRANSIT -> RECEIVED) y soporte de ráfaga RFID/barcode
CREATE TABLE IF NOT EXISTS traspasos_sucursal (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    folio               VARCHAR(64) NOT NULL UNIQUE,
    sucursal_origen_id  UUID NOT NULL REFERENCES sucursales(id),
    sucursal_destino_id UUID NOT NULL REFERENCES sucursales(id),
    estado              VARCHAR(24) NOT NULL DEFAULT 'IN_TRANSIT'
                        CHECK (estado IN ('BORRADOR', 'IN_TRANSIT', 'RECEIVED', 'CANCELADO')),
    enviado_en          TIMESTAMPTZ NULL,
    recibido_en         TIMESTAMPTZ NULL,
    creado_por          UUID NOT NULL,
    creado_en           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_sucursales_distintas CHECK (sucursal_origen_id <> sucursal_destino_id)
);

CREATE TABLE IF NOT EXISTS traspaso_items (
    id                  BIGSERIAL PRIMARY KEY,
    traspaso_id         UUID NOT NULL REFERENCES traspasos_sucursal(id) ON DELETE CASCADE,
    producto_id         UUID NOT NULL,
    package_uid         VARCHAR(24) NULL REFERENCES paquetes_inventario(package_uid),
    batch_number        VARCHAR(64) NULL,
    cantidad_enviada    NUMERIC(14,4) NOT NULL CHECK (cantidad_enviada > 0),
    cantidad_recibida   NUMERIC(14,4) NOT NULL DEFAULT 0 CHECK (cantidad_recibida >= 0),
    recibido_en_rafaga  BOOLEAN NOT NULL DEFAULT FALSE
);

-- 5. Control de idempotencia para ingesta de ventas POS externo
CREATE TABLE IF NOT EXISTS ingesta_pos_lotes (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sucursal_id         UUID NOT NULL REFERENCES sucursales(id),
    fecha_corte         DATE NOT NULL,
    archivo_sha256      CHAR(64) NOT NULL,
    nombre_archivo      VARCHAR(255) NULL,
    total_lineas        INTEGER NOT NULL DEFAULT 0,
    estado              VARCHAR(24) NOT NULL DEFAULT 'PROCESADO'
                        CHECK (estado IN ('PROCESADO', 'RECHAZADO_DUPLICADO', 'ERROR')),
    creado_en           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_ingesta_pos_idempotencia UNIQUE (sucursal_id, fecha_corte, archivo_sha256)
);

-- 6. Conciliación a 3 vías (Kardex Teórico vs Conteo Físico RFID/Barcode vs Sistema Externo)
CREATE TABLE IF NOT EXISTS conciliaciones_tres_vias (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sucursal_id         UUID NOT NULL REFERENCES sucursales(id),
    fecha_corte         DATE NOT NULL,
    origen_externo      VARCHAR(32) NOT NULL DEFAULT 'METRC',
    estado              VARCHAR(24) NOT NULL DEFAULT 'ABIERTA'
                        CHECK (estado IN ('ABIERTA', 'CON_DIFERENCIAS', 'CONCILIADA')),
    generado_por        UUID NOT NULL,
    creado_en           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_conciliacion_sucursal_fecha UNIQUE (sucursal_id, fecha_corte, origen_externo)
);

CREATE TABLE IF NOT EXISTS conciliacion_tres_vias_lineas (
    id                      BIGSERIAL PRIMARY KEY,
    conciliacion_id         UUID NOT NULL REFERENCES conciliaciones_tres_vias(id) ON DELETE CASCADE,
    producto_id             UUID NOT NULL,
    package_uid             VARCHAR(24) NULL,
    batch_number            VARCHAR(64) NULL,
    stock_teorico_kardex    NUMERIC(14,4) NOT NULL DEFAULT 0,
    conteo_fisico           NUMERIC(14,4) NOT NULL DEFAULT 0,
    inventario_externo      NUMERIC(14,4) NOT NULL DEFAULT 0,
    diff_fisico_vs_teorico  NUMERIC(14,4) NOT NULL,
    diff_externo_vs_teorico NUMERIC(14,4) NOT NULL,
    diff_fisico_vs_externo  NUMERIC(14,4) NOT NULL,
    tiene_discrepancia      BOOLEAN NOT NULL DEFAULT FALSE,
    detalle_discrepancia    TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_conciliacion_lineas_discrepancia
    ON conciliacion_tres_vias_lineas (conciliacion_id)
    WHERE tiene_discrepancia = TRUE;
