package cl.duocuc.bancoxyz.batch.cuentasanuales.processor;

import cl.duocuc.bancoxyz.batch.common.exception.DataValidationException;
import cl.duocuc.bancoxyz.batch.cuentasanuales.model.CuentaAnualProcesada;
import cl.duocuc.bancoxyz.batch.cuentasanuales.model.CuentaAnualRaw;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Corrige y valida movimientos de cuentas_anuales.csv
 */
@Component
@StepScope
public class CuentaAnualItemProcessor implements ItemProcessor<CuentaAnualRaw, CuentaAnualProcesada> {

    private static final Logger log = LoggerFactory.getLogger(CuentaAnualItemProcessor.class);

    private static final DateTimeFormatter FORMATO_ISO = DateTimeFormatter.ofPattern("yyyy-MM-dd", Locale.forLanguageTag("es-CL"));
    private static final DateTimeFormatter FORMATO_LEGACY = DateTimeFormatter.ofPattern("yyyy/MM/dd", Locale.forLanguageTag("es-CL"));
    private static final String DESCRIPCION_POR_DEFECTO = "Sin descripción registrada";

    // Set thread-safe: con @StepScope esta instancia es única y se comparte entre
    // los 3 hilos del TaskExecutor (ver detalle en TransaccionItemProcessor).
    private final Set<String> registrosVistos = ConcurrentHashMap.newKeySet();

    @Override
    public CuentaAnualProcesada process(CuentaAnualRaw raw) {
        Long cuentaId = parsearId(raw);
        LocalDate fecha = parsearFecha(raw);
        BigDecimal monto = parsearMonto(raw);
        String transaccion = raw.getTransaccion() == null ? "" : raw.getTransaccion().trim().toLowerCase(Locale.ROOT);
        String descripcion = (raw.getDescripcion() == null || raw.getDescripcion().isBlank())
                ? DESCRIPCION_POR_DEFECTO
                : raw.getDescripcion().trim();

        String claveDuplicado = cuentaId + "|" + fecha + "|" + transaccion + "|" + monto.toPlainString();
        if (!registrosVistos.add(claveDuplicado)) {
            log.warn("Movimiento anual duplicado detectado y filtrado: {}", raw);
            return null;
        }

        CuentaAnualProcesada procesada = new CuentaAnualProcesada();
        procesada.setCuentaId(cuentaId);
        procesada.setFecha(fecha);
        procesada.setTransaccion(transaccion);
        procesada.setMonto(monto);
        procesada.setDescripcion(descripcion);

        if (monto.compareTo(BigDecimal.ZERO) == 0) {
            procesada.setAnomalia(true);
            procesada.setMotivoAnomalia("Monto igual a cero, no representa un movimiento real");
        }

        return procesada;
    }

    private Long parsearId(CuentaAnualRaw raw) {
        try {
            return Long.parseLong(raw.getCuentaId().trim());
        } catch (Exception e) {
            throw new DataValidationException("cuenta_id inválido: " + raw, e);
        }
    }

    private LocalDate parsearFecha(CuentaAnualRaw raw) {
        if (raw.getFecha() == null || raw.getFecha().isBlank()) {
            throw new DataValidationException("Fecha vacía en movimiento: " + raw);
        }
        String v = raw.getFecha().trim();
        try {
            return LocalDate.parse(v, FORMATO_ISO);
        } catch (DateTimeParseException ex) {
            try {
                return LocalDate.parse(v, FORMATO_LEGACY);
            } catch (DateTimeParseException ex2) {
                throw new DataValidationException("Formato de fecha irrecuperable en movimiento: " + raw, ex2);
            }
        }
    }

    private BigDecimal parsearMonto(CuentaAnualRaw raw) {
        if (raw.getMonto() == null || raw.getMonto().isBlank()) {
            throw new DataValidationException("Monto vacío en movimiento: " + raw);
        }
        try {
            return new BigDecimal(raw.getMonto().trim());
        } catch (NumberFormatException e) {
            throw new DataValidationException("Monto no numérico en movimiento: " + raw, e);
        }
    }
}
