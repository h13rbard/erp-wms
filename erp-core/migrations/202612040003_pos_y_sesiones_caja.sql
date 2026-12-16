CREATE TYPE estado_sesion_caja AS ENUM ('ABIERTA', 'CERRADA_CUADRADA', 'CERRADA_CON_DIFERENCIA', 'AUDITADA');
CREATE TYPE metodo_pago AS ENUM ('EFECTIVO', 'TARJETA_DEBITO', 'TARJETA_CREDITO', 'TRANSFERENCIA', 'VALES');

CREATE TABLE cajas_registradoras (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    sucursal_id UUID NOT NULL REFERENCES sucursales(id) ON DELETE RESTRICT,
    almacen_despacho_id UUID NOT NULL REFERENCES almacenes(id) ON DELETE RESTRICT,
    nombre VARCHAR(80) NOT NULL,
    activa BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE sesiones_caja (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    caja_id UUID NOT NULL REFERENCES cajas_registradoras(id) ON DELETE RESTRICT,
    cajero_apertura_id UUID NOT NULL,
    cajero_cierre_id UUID,
    estado estado_sesion_caja NOT NULL DEFAULT 'ABIERTA',
    fondo_inicial NUMERIC(14, 2) NOT NULL CHECK (fondo_inicial >= 0),
    total_esperado_efectivo NUMERIC(14, 2),
    total_esperado_tarjeta NUMERIC(14, 2),
    total_esperado_transferencia NUMERIC(14, 2),
    total_declarado_efectivo NUMERIC(14, 2),
    total_declarado_tarjeta NUMERIC(14, 2),
    total_declarado_transferencia NUMERIC(14, 2),
    diferencia_efectivo NUMERIC(14, 2) GENERATED ALWAYS AS (total_declarado_efectivo - total_esperado_efectivo) STORED,
    abierta_en TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cerrada_en TIMESTAMPTZ,
    observaciones_cierre TEXT
);

CREATE UNIQUE INDEX idx_una_sesion_abierta_por_caja 
ON sesiones_caja (caja_id) 
WHERE estado = 'ABIERTA';

CREATE TABLE ventas (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    sesion_caja_id UUID NOT NULL REFERENCES sesiones_caja(id) ON DELETE RESTRICT,
    sucursal_id UUID NOT NULL REFERENCES sucursales(id) ON DELETE RESTRICT,
    folio_ticket VARCHAR(50) UNIQUE NOT NULL,
    subtotal NUMERIC(14, 2) NOT NULL,
    impuestos NUMERIC(14, 2) NOT NULL,
    total NUMERIC(14, 2) NOT NULL,
    cancelada BOOLEAN NOT NULL DEFAULT FALSE,
    creada_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE ventas_detalles (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    venta_id UUID NOT NULL REFERENCES ventas(id) ON DELETE CASCADE,
    producto_id UUID NOT NULL REFERENCES productos(id) ON DELETE RESTRICT,
    cantidad NUMERIC(14, 4) NOT NULL CHECK (cantidad > 0),
    precio_unitario NUMERIC(14, 4) NOT NULL,
    costo_historico_momento NUMERIC(14, 4) NOT NULL,
    subtotal NUMERIC(14, 2) NOT NULL
);

CREATE TABLE ventas_pagos (
    id UUID PRIMARY KEY DEFAULT uuidv7(),
    venta_id UUID NOT NULL REFERENCES ventas(id) ON DELETE CASCADE,
    metodo metodo_pago NOT NULL,
    monto NUMERIC(14, 2) NOT NULL CHECK (monto > 0),
    referencia_bancaria VARCHAR(100)
);
