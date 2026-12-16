CREATE TYPE tipo_movimiento_kardex AS ENUM (
    'ENTRADA_COMPRA',
    'SALIDA_VENTA',
    'TRASPASO_SALIDA',
    'TRASPASO_ENTRADA',
    'AJUSTE_POSITIVO',
    'AJUSTE_NEGATIVO',
    'DEVOLUCION_CLIENTE',
    'DEVOLUCION_PROVEEDOR'
);

CREATE TABLE kardex_movimientos (
    id BIGSERIAL PRIMARY KEY,
    folio_operacion UUID NOT NULL,
    almacen_id UUID NOT NULL REFERENCES almacenes(id) ON DELETE RESTRICT,
    producto_id UUID NOT NULL REFERENCES productos(id) ON DELETE RESTRICT,
    usuario_id UUID NOT NULL,
    tipo tipo_movimiento_kardex NOT NULL,
    referencia_documento VARCHAR(100) NOT NULL,
    cantidad NUMERIC(14, 4) NOT NULL CHECK (cantidad > 0),
    saldo_anterior NUMERIC(14, 4) NOT NULL,
    saldo_nuevo NUMERIC(14, 4) NOT NULL,
    costo_unitario NUMERIC(14, 4) NOT NULL CHECK (costo_unitario >= 0),
    costo_promedio_resultante NUMERIC(14, 4) NOT NULL CHECK (costo_promedio_resultante >= 0),
    notas TEXT,
    creado_en TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_kardex_almacen_producto ON kardex_movimientos (almacen_id, producto_id, id DESC);
CREATE INDEX idx_kardex_folio ON kardex_movimientos (folio_operacion);

CREATE OR REPLACE FUNCTION fn_proteger_kardex_inmutable()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'VIOLACIÓN DE AUDITORÍA: Los registros de kardex_movimientos son inmutables y no pueden modificarse ni eliminarse.';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_kardex_inmutable
BEFORE UPDATE OR DELETE ON kardex_movimientos
FOR EACH ROW EXECUTE FUNCTION fn_proteger_kardex_inmutable();
