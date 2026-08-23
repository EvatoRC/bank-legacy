package cl.duocuc.bancoxyz.batch.transacciones.processor;

import cl.duocuc.bancoxyz.batch.common.exception.DataValidationException;
import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionProcesada;
import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionRaw;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Corrige y valida cada fila de transacciones.csv.
 *
 * Reglas aplicadas:
 *  - formatos de fecha inconsistentes (yyyy/MM/dd) -> se normalizan a yyyy-MM-dd.
 *  - fecha o monto imposibles de interpretar -> DataValidationException (se omite via skip policy).
 *  - montos negativos o cero -> se marcan como anomalía (no se descartan: se auditan).
 *  - tipo de transacción distinto de "debito"/"credito" -> se marca como anomalía.
 *  - registros duplicados (misma fecha + monto + tipo) -> se filtran devolviendo null.
 *
 * @StepScope: se crea una instancia nueva por cada ejecución del Step, así el Set
 * de duplicados no arrastra estado entre ejecuciones distintas del Job.
 *
 * IMPORTANTE esta instancia es ÚNICA por ejecución del Step y es COMPARTIDA por los 3 hilos del TaskExecutor -
 * no hay una copia por hilo. Por eso registrosVistos usa un Set respaldado en ConcurrentHashMap: un HashSet normal, escrito desde 3 hilos a la vez, corrompe
 * su estructura interna o lanza ConcurrentModificationException de forma intermitente.
 */
@Component
@StepScope
public class TransaccionItemProcessor implements ItemProcessor<TransaccionRaw, TransaccionProcesada> {

    private static final Logger log = LoggerFactory.getLogger(TransaccionItemProcessor.class);

    private static final DateTimeFormatter FORMATO_ISO = DateTimeFormatter.ofPattern("yyyy-MM-dd", Locale.forLanguageTag("es-CL"));
    private static final DateTimeFormatter FORMATO_LEGACY = DateTimeFormatter.ofPattern("yyyy/MM/dd", Locale.forLanguageTag("es-CL"));
    private static final Set<String> TIPOS_VALIDOS = Set.of("debito", "credito");

    private final Set<String> registrosVistos = ConcurrentHashMap.newKeySet();

    @Override
    public TransaccionProcesada process(TransaccionRaw raw) {
        LocalDate fecha = parsearFecha(raw.getFecha(), raw);
        BigDecimal monto = parsearMonto(raw.getMonto(), raw);
        Long id = parsearId(raw.getId(), raw);

        String tipo = raw.getTipo() == null ? "" : raw.getTipo().trim().toLowerCase(Locale.ROOT);

        String claveDuplicado = fecha + "|" + monto.toPlainString() + "|" + tipo;
        if (!registrosVistos.add(claveDuplicado)) {
            log.warn("Transacción duplicada detectada y filtrada: {}", raw);
            return null; // ItemProcessor filtering: Spring Batch la excluye del write y suma filterCount
        }

        TransaccionProcesada procesada = new TransaccionProcesada();
        procesada.setId(id);
        procesada.setFecha(fecha);
        procesada.setMonto(monto);
        procesada.setTipo(tipo);

        if (monto.compareTo(BigDecimal.ZERO) <= 0) {
            procesada.setAnomalia(true);
            procesada.setMotivoAnomalia("Monto negativo o igual a cero");
        } else if (!TIPOS_VALIDOS.contains(tipo)) {
            procesada.setAnomalia(true);
            procesada.setMotivoAnomalia("Tipo de transacción no reconocido: " + raw.getTipo());
        }

        return procesada;
    }

    private Long parsearId(String valor, TransaccionRaw raw) {
        try {
            return Long.parseLong(valor.trim());
        } catch (Exception e) {
            throw new DataValidationException("ID de transacción inválido en registro: " + raw, e);
        }
    }

    private LocalDate parsearFecha(String valor, TransaccionRaw raw) {
        if (valor == null || valor.isBlank()) {
            throw new DataValidationException("Fecha vacía en registro: " + raw);
        }
        String v = valor.trim();
        try {
            return LocalDate.parse(v, FORMATO_ISO);
        } catch (DateTimeParseException ex) {
            try {
                return LocalDate.parse(v, FORMATO_LEGACY);
            } catch (DateTimeParseException ex2) {
                throw new DataValidationException("Formato de fecha irrecuperable en registro: " + raw, ex2);
            }
        }
    }

    private BigDecimal parsearMonto(String valor, TransaccionRaw raw) {
        if (valor == null || valor.isBlank()) {
            throw new DataValidationException("Monto vacío en registro: " + raw);
        }
        try {
            return new BigDecimal(valor.trim());
        } catch (NumberFormatException e) {
            throw new DataValidationException("Monto no numérico en registro: " + raw, e);
        }
    }
}
