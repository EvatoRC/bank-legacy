package cl.duocuc.bancoxyz.batch.intereses.processor;

import cl.duocuc.bancoxyz.batch.common.exception.DataValidationException;
import cl.duocuc.bancoxyz.batch.intereses.model.CuentaInteresProcesada;
import cl.duocuc.bancoxyz.batch.intereses.model.CuentaInteresRaw;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Valida y calcula intereses mensuales sobre las cuentas del sistema legacy.
 *
 * Reglas:
 *  - Edad fuera de rango humano razonable (0-100) -> dato no confiable, se skipea.
 *  - Saldo vacío/no numérico -> no se puede calcular interés, se omite skipea.
 *  - Registros duplicados (mismo cuenta_id + nombre +saldo + edad + tipo) -> se filtran (return null).
 *    Se incluye cuenta_id en la clave: dos cuentas con distinto identificador son cuentas
 *    distintas aunque compartan titular y saldo, por lo que ambas deben procesarse.
 *  - Tasa de interés mensual según tipo de producto:
 *      ahorro   -> 1.5%
 *      prestamo -> 2.0%
 *      hipoteca -> 2.5%
 *    (tipos no reconocidos -> se omiten, no se puede tasar el producto).
 */
@Component
@StepScope
public class InteresItemProcessor implements ItemProcessor<CuentaInteresRaw, CuentaInteresProcesada> {

    private static final Logger log = LoggerFactory.getLogger(InteresItemProcessor.class);

    private static final Map<String, BigDecimal> TASAS_MENSUALES = Map.of(
            "ahorro", new BigDecimal("0.015"),
            "prestamo", new BigDecimal("0.020"),
            "hipoteca", new BigDecimal("0.025")
    );

    private static final int EDAD_MINIMA = 0;
    private static final int EDAD_MAXIMA = 100;

    // Set thread-safe: con @StepScope esta instancia es única y se comparte entre
    // los 3 hilos del TaskExecutor (ver detalle en TransaccionItemProcessor).
    private final Set<String> registrosVistos = ConcurrentHashMap.newKeySet();

    @Override
    public CuentaInteresProcesada process(CuentaInteresRaw raw) {
        Long cuentaId = parsearId(raw);
        Integer edad = parsearEdad(raw);
        BigDecimal saldo = parsearSaldo(raw);
        String tipo = raw.getTipo() == null ? "" : raw.getTipo().trim().toLowerCase(Locale.ROOT);
        String nombre = raw.getNombre() == null ? "" : raw.getNombre().trim();

        if (edad < EDAD_MINIMA || edad > EDAD_MAXIMA) {
            throw new DataValidationException("Edad fuera de rango válido (%d) en cuenta %s".formatted(edad, raw));
        }

        BigDecimal tasa = TASAS_MENSUALES.get(tipo);
        if (tasa == null) {
            throw new DataValidationException("Tipo de producto no reconocido para calcular interés: " + raw);
        }

        String claveDuplicado = cuentaId + "|" + nombre.toLowerCase(Locale.ROOT) + "|" + saldo.toPlainString() + "|" + edad + "|" + tipo;
        if (!registrosVistos.add(claveDuplicado)) {
            log.warn("Cuenta duplicada detectada y filtrada: {}", raw);
            return null;
        }

        BigDecimal saldoFinal = saldo.add(saldo.multiply(tasa)).setScale(2, RoundingMode.HALF_UP);

        CuentaInteresProcesada procesada = new CuentaInteresProcesada();
        procesada.setCuentaId(cuentaId);
        procesada.setNombre(nombre);
        procesada.setSaldoInicial(saldo);
        procesada.setEdad(edad);
        procesada.setTipo(tipo);
        procesada.setTasaAplicada(tasa);
        procesada.setSaldoFinal(saldoFinal);
        return procesada;
    }

    private Long parsearId(CuentaInteresRaw raw) {
        try {
            return Long.parseLong(raw.getCuentaId().trim());
        } catch (Exception e) {
            throw new DataValidationException("cuenta_id inválido: " + raw, e);
        }
    }

    private Integer parsearEdad(CuentaInteresRaw raw) {
        try {
            return Integer.parseInt(raw.getEdad().trim());
        } catch (Exception e) {
            throw new DataValidationException("Edad no numérica: " + raw, e);
        }
    }

    private BigDecimal parsearSaldo(CuentaInteresRaw raw) {
        if (raw.getSaldo() == null || raw.getSaldo().isBlank()) {
            throw new DataValidationException("Saldo vacío, no se puede calcular interés: " + raw);
        }
        try {
            BigDecimal saldo = new BigDecimal(raw.getSaldo().trim());
            if (saldo.compareTo(BigDecimal.ZERO) < 0) {
                throw new DataValidationException("Saldo negativo, dato inconsistente: " + raw);
            }
            return saldo;
        } catch (NumberFormatException e) {
            throw new DataValidationException("Saldo no numérico: " + raw, e);
        }
    }
}
