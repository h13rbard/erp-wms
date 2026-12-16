CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TYPE tipo_almacen AS ENUM ('GENERAL', 'SUCURSAL', 'TRANSITO', 'MERMA');

CREATE TABLE sucursales (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    codigo VARCHAR(20) UNIQUE NOT NULL,
    nombre VARCHAR(120) NOT NULL,
    direccion TEXT,
    activa BOOLEAN NOT NULL DEFAULT TRUE,
    creado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE almacenes (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    sucursal_id UUID REFERENCES sucursales(id) ON DELETE RESTRICT,
    codigo VARCHAR(20) UNIQUE NOT NULL,
    nombre VARCHAR(120) NOT NULL,
    tipo tipo_almacen NOT NULL,
    activo BOOLEAN NOT NULL DEFAULT TRUE,
    creado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE productos (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    sku VARCHAR(50) UNIQUE NOT NULL,
    codigo_barras VARCHAR(50) UNIQUE,
    nombre VARCHAR(200) NOT NULL,
    unidad_medida VARCHAR(20) NOT NULL DEFAULT 'PZA',
    es_inventariable BOOLEAN NOT NULL DEFAULT TRUE,
    tasa_iva NUMERIC(5, 4) NOT NULL DEFAULT 0.1600,
    activo BOOLEAN NOT NULL DEFAULT TRUE,
    creado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE existencias_actuales (
    almacen_id UUID NOT NULL REFERENCES almacenes(id) ON DELETE RESTRICT,
    producto_id UUID NOT NULL REFERENCES productos(id) ON DELETE RESTRICT,
    cantidad_disponible NUMERIC(14, 4) NOT NULL DEFAULT 0 CHECK (cantidad_disponible >= 0),
    costo_promedio_ponderado NUMERIC(14, 4) NOT NULL DEFAULT 0 CHECK (costo_promedio_ponderado >= 0),
    ultima_actualizacion TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (almacen_id, producto_id)
);
