-- Catálogo base de proveedores para soportar proveedor_id y reportes por proveedor
CREATE TABLE IF NOT EXISTS proveedores (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    clave_prov VARCHAR(60) UNIQUE,
    nombre VARCHAR(180) NOT NULL,
    activo BOOLEAN NOT NULL DEFAULT TRUE,
    creado_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    actualizado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Extensión de productos con campos operativos de CodeIgniter
ALTER TABLE productos
    ADD COLUMN IF NOT EXISTS clave_art VARCHAR(60) UNIQUE,
    ADD COLUMN IF NOT EXISTS clave_prov VARCHAR(60),
    ADD COLUMN IF NOT EXISTS marca VARCHAR(60),
    ADD COLUMN IF NOT EXISTS unidad VARCHAR(30),
    ADD COLUMN IF NOT EXISTS precio_compra NUMERIC(14, 6) NOT NULL DEFAULT 0 CHECK (precio_compra >= 0),
    ADD COLUMN IF NOT EXISTS precio_uni NUMERIC(14, 6) NOT NULL DEFAULT 0 CHECK (precio_uni >= 0),
    ADD COLUMN IF NOT EXISTS precio_venta_aux NUMERIC(14, 4) NOT NULL DEFAULT 0 CHECK (precio_venta_aux >= 0),
    ADD COLUMN IF NOT EXISTS precio_venta NUMERIC(14, 4) NOT NULL DEFAULT 0 CHECK (precio_venta >= 0),
    ADD COLUMN IF NOT EXISTS localizacion VARCHAR(100),
    ADD COLUMN IF NOT EXISTS minimo NUMERIC(14, 4) NOT NULL DEFAULT 0 CHECK (minimo >= 0),
    ADD COLUMN IF NOT EXISTS clasif VARCHAR(10),
    ADD COLUMN IF NOT EXISTS proveedor_id UUID REFERENCES proveedores(id),
    ADD COLUMN IF NOT EXISTS actualiza BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS act_pre DATE,
    ADD COLUMN IF NOT EXISTS ult_vta DATE,
    ADD COLUMN IF NOT EXISTS baja BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS url TEXT;

CREATE INDEX IF NOT EXISTS idx_productos_clave_art ON productos(clave_art);
CREATE INDEX IF NOT EXISTS idx_productos_proveedor ON productos(proveedor_id) WHERE proveedor_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_productos_baja_clasif ON productos(baja, clasif);

-- Tipos de movimiento adicionales para conversión / reempaque
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_type WHERE typname = 'tipo_movimiento_kardex') THEN
        ALTER TYPE tipo_movimiento_kardex ADD VALUE IF NOT EXISTS 'ENTRADA_CONVERSION';
        ALTER TYPE tipo_movimiento_kardex ADD VALUE IF NOT EXISTS 'SALIDA_CONVERSION';
    END IF;
END
$$;

-- Bitácora de cambios en campos del producto (precio_venta, costo, existencias, etc.)
CREATE TABLE IF NOT EXISTS historial_productos (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    producto_id UUID NOT NULL REFERENCES productos(id),
    campo VARCHAR(60) NOT NULL,
    valor_original TEXT NOT NULL,
    valor_nuevo TEXT NOT NULL,
    usuario_id UUID,
    registrado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_historial_productos_prod_fecha
    ON historial_productos(producto_id, registrado_en DESC);
