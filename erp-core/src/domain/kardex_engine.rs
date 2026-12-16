// src/domain/kardex_engine.rs
use crate::domain::models::{EstadoExistencia, ResultadoConversion, ResultadoMovimiento};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ErrorDominioKardex {
    #[error("La cantidad debe ser mayor que cero")]
    CantidadInvalida,
    #[error("El costo unitario no puede ser negativo")]
    CostoNegativo,
    #[error("El divisor de conversión debe ser mayor que cero")]
    FactorConversionInvalido,
    #[error("Existencia insuficiente: disponible {disponible}, requerida {requerida}")]
    ExistenciaInsuficiente {
        disponible: Decimal,
        requerida: Decimal,
    },
    #[error("Error aritmético en cálculo decimal")]
    OverflowDecimal,
}

/// Registra una entrada (compra, ajuste positivo, devolución de cliente)
/// recalculando el Costo Promedio Ponderado (CPP).
pub fn aplicar_entrada(
    estado_actual: &EstadoExistencia,
    cantidad: Decimal,
    costo_unitario_entrada: Decimal,
) -> Result<ResultadoMovimiento, ErrorDominioKardex> {
    if cantidad <= Decimal::ZERO {
        return Err(ErrorDominioKardex::CantidadInvalida);
    }
    if costo_unitario_entrada < Decimal::ZERO {
        return Err(ErrorDominioKardex::CostoNegativo);
    }

    let saldo_anterior = estado_actual.cantidad;
    let saldo_nuevo = saldo_anterior
        .checked_add(cantidad)
        .ok_or(ErrorDominioKardex::OverflowDecimal)?;

    let valor_anterior = saldo_anterior
        .checked_mul(estado_actual.costo_promedio)
        .ok_or(ErrorDominioKardex::OverflowDecimal)?;
    let valor_entrada = cantidad
        .checked_mul(costo_unitario_entrada)
        .ok_or(ErrorDominioKardex::OverflowDecimal)?;

    let costo_promedio_resultante = if saldo_nuevo > Decimal::ZERO {
        let suma_valores = valor_anterior
            .checked_add(valor_entrada)
            .ok_or(ErrorDominioKardex::OverflowDecimal)?;
        (suma_valores / saldo_nuevo).round_dp(6)
    } else {
        Decimal::ZERO
    };

    Ok(ResultadoMovimiento {
        cantidad_movida: cantidad,
        saldo_anterior,
        saldo_nuevo,
        costo_unitario: costo_unitario_entrada.round_dp(6),
        costo_promedio_resultante,
    })
}

/// Registra una salida (venta, traspaso salida, ajuste negativo, devolución a proveedor)
/// conservando el costo promedio vigente del almacén y validando existencias.
pub fn aplicar_salida(
    estado_actual: &EstadoExistencia,
    cantidad: Decimal,
    permitir_stock_negativo: bool,
) -> Result<ResultadoMovimiento, ErrorDominioKardex> {
    if cantidad <= Decimal::ZERO {
        return Err(ErrorDominioKardex::CantidadInvalida);
    }
    if !permitir_stock_negativo && estado_actual.cantidad < cantidad {
        return Err(ErrorDominioKardex::ExistenciaInsuficiente {
            disponible: estado_actual.cantidad,
            requerida: cantidad,
        });
    }

    let saldo_anterior = estado_actual.cantidad;
    let saldo_nuevo = saldo_anterior
        .checked_sub(cantidad)
        .ok_or(ErrorDominioKardex::OverflowDecimal)?;

    Ok(ResultadoMovimiento {
        cantidad_movida: cantidad,
        saldo_anterior,
        saldo_nuevo,
        costo_unitario: estado_actual.costo_promedio.round_dp(6),
        costo_promedio_resultante: estado_actual.costo_promedio.round_dp(6),
    })
}

/// Calcula una conversión entre producto origen y producto destino
/// (operador == 1 multiplica por `factor2`; cualquier otro valor divide entre `factor2`).
pub fn calcular_conversion(
    origen: &EstadoExistencia,
    destino: &EstadoExistencia,
    cantidad_a_convertir: Decimal,
    factor1: Decimal,
    factor2: Decimal,
    operador: i32,
) -> Result<ResultadoConversion, ErrorDominioKardex> {
    if factor1 <= Decimal::ZERO || factor2 <= Decimal::ZERO {
        return Err(ErrorDominioKardex::FactorConversionInvalido);
    }

    let salida_origen = aplicar_salida(origen, cantidad_a_convertir, false)?;

    let base_proporcion = cantidad_a_convertir
        .checked_div(factor1)
        .ok_or(ErrorDominioKardex::OverflowDecimal)?;

    let cantidad_convertida_destino = if operador == 1 {
        base_proporcion
            .checked_mul(factor2)
            .ok_or(ErrorDominioKardex::OverflowDecimal)?
    } else {
        base_proporcion
            .checked_div(factor2)
            .ok_or(ErrorDominioKardex::OverflowDecimal)?
    }
    .round_dp(4);

    if cantidad_convertida_destino <= Decimal::ZERO {
        return Err(ErrorDominioKardex::CantidadInvalida);
    }

    let valor_trasladado = cantidad_a_convertir
        .checked_mul(origen.costo_promedio)
        .ok_or(ErrorDominioKardex::OverflowDecimal)?;

    let costo_unitario_equivalente_destino = (valor_trasladado / cantidad_convertida_destino).round_dp(6);

    let entrada_destino = aplicar_entrada(destino, cantidad_convertida_destino, costo_unitario_equivalente_destino)?;

    Ok(ResultadoConversion {
        salida_origen,
        entrada_destino,
        cantidad_convertida_destino,
    })
}

/// Redondeo a pasos de 0.5 equivalente a la regla de `actualizar_precios` en Producto_model.
pub fn redondear_a_medio_peso(precio_compra: Decimal, multiplicador: Decimal) -> Decimal {
    let bruto = precio_compra * multiplicador;
    let entero = bruto.trunc();
    let fraccion = bruto - entero;
    let medio = dec!(0.5);

    if fraccion >= medio {
        if fraccion == medio {
            bruto.round_dp(2)
        } else {
            (entero + Decimal::ONE).round_dp(2)
        }
    } else if fraccion == Decimal::ZERO {
        bruto.round_dp(2)
    } else {
        (entero + medio).round_dp(2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prueba_costo_promedio_y_salida() {
        let inicial = EstadoExistencia {
            cantidad: dec!(10),
            costo_promedio: dec!(100.00),
        };
        let tras_entrada = aplicar_entrada(&inicial, dec!(10), dec!(120.00)).unwrap();
        assert_eq!(tras_entrada.saldo_nuevo, dec!(20));
        assert_eq!(tras_entrada.costo_promedio_resultante, dec!(110.000000));

        let estado_post_entrada = EstadoExistencia {
            cantidad: tras_entrada.saldo_nuevo,
            costo_promedio: tras_entrada.costo_promedio_resultante,
        };
        let tras_salida = aplicar_salida(&estado_post_entrada, dec!(5), false).unwrap();
        assert_eq!(tras_salida.saldo_nuevo, dec!(15));
        assert_eq!(tras_salida.costo_promedio_resultante, dec!(110.000000));
    }

    #[test]
    fn prueba_conversion_multiplicacion() {
        let origen = EstadoExistencia {
            cantidad: dec!(2),
            costo_promedio: dec!(240.00),
        };
        let destino = EstadoExistencia {
            cantidad: dec!(12),
            costo_promedio: dec!(10.00),
        };
        // 1 unidad origen equivale a 12 unidades destino (operador = 1)
        let conv = calcular_conversion(&origen, &destino, dec!(1), dec!(1), dec!(12), 1).unwrap();
        assert_eq!(conv.salida_origen.saldo_nuevo, dec!(1));
        assert_eq!(conv.cantidad_convertida_destino, dec!(12.0000));
        assert_eq!(conv.entrada_destino.saldo_nuevo, dec!(24.0000));
        assert_eq!(conv.entrada_destino.costo_promedio_resultante, dec!(15.000000));
    }
}

#[cfg(test)]
mod tests_conversion {
    use super::*;

    #[test]
    fn prueba_conversion_parcial_con_factores_y_multiplicacion() {
        // Producto origen: 10 unidades a $240.00 c/u
        let origen = EstadoExistencia {
            cantidad: dec!(10),
            costo_promedio: dec!(240.00),
        };
        // Producto destino: 5 unidades a $15.00 c/u
        let destino = EstadoExistencia {
            cantidad: dec!(5),
            costo_promedio: dec!(15.00),
        };

        // Convertimos 2 unidades del origen (cantidad_a_convertir = 2).
        // Regla: (2 / factor1(1)) * factor2(12) = 24 unidades destino.
        // Valor trasladado: 2 * 240 = $480.00 -> costo unitario equivalente destino: 480 / 24 = $20.00.
        // Nuevo costo promedio destino: ((5 * 15) + (24 * 20)) / (5 + 24) = (75 + 480) / 29 = 555 / 29 = 19.137931...
        let res = calcular_conversion(
            &origen,
            &destino,
            dec!(2),
            dec!(1),
            dec!(12),
            1,
        )
        .expect("La conversión debería ser válida");

        assert_eq!(res.salida_origen.cantidad_movida, dec!(2));
        assert_eq!(res.salida_origen.saldo_anterior, dec!(10));
        assert_eq!(res.salida_origen.saldo_nuevo, dec!(8));

        assert_eq!(res.cantidad_convertida_destino, dec!(24.0000));
        assert_eq!(res.entrada_destino.saldo_anterior, dec!(5));
        assert_eq!(res.entrada_destino.saldo_nuevo, dec!(29.0000));
        assert_eq!(
            res.entrada_destino.costo_promedio_resultante,
            dec!(19.137931)
        );
    }

    #[test]
    fn prueba_conversion_con_division_y_factores_no_unitarios() {
        // Origen: 20 unidades a $50.00 c/u
        let origen = EstadoExistencia {
            cantidad: dec!(20),
            costo_promedio: dec!(50.00),
        };
        // Destino: 0 unidades iniciales
        let destino = EstadoExistencia {
            cantidad: dec!(0),
            costo_promedio: dec!(0.00),
        };

        // cantidad_a_convertir = 10, factor1 = 2, factor2 = 5, operador = 2 (divide entre factor2)
        // base_proporcion = 10 / 2 = 5
        // cantidad_convertida_destino = 5 / 5 = 1.0000
        // valor_trasladado = 10 * 50 = 500 -> costo unitario destino = 500 / 1 = 500.000000
        let res = calcular_conversion(
            &origen,
            &destino,
            dec!(10),
            dec!(2),
            dec!(5),
            2,
        )
        .expect("La conversión con división debería ser válida");

        assert_eq!(res.salida_origen.saldo_nuevo, dec!(10));
        assert_eq!(res.cantidad_convertida_destino, dec!(1.0000));
        assert_eq!(res.entrada_destino.saldo_nuevo, dec!(1.0000));
        assert_eq!(
            res.entrada_destino.costo_promedio_resultante,
            dec!(500.000000)
        );
    }

    #[test]
    fn prueba_conversion_falla_si_excede_existencia() {
        let origen = EstadoExistencia {
            cantidad: dec!(3),
            costo_promedio: dec!(100.00),
        };
        let destino = EstadoExistencia {
            cantidad: dec!(0),
            costo_promedio: dec!(0.00),
        };

        let err = calcular_conversion(&origen, &destino, dec!(5), dec!(1), dec!(10), 1)
            .unwrap_err();

        assert_eq!(
            err,
            ErrorDominioKardex::ExistenciaInsuficiente {
                disponible: dec!(3),
                requerida: dec!(5),
            }
        );
    }
}
