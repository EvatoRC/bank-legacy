package cl.duocuc.bancoxyz.batch.transacciones.processor;

import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionRaw;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDate;

/**
 * Política de "omisión" (skip) en acción: cuando el ItemProcessor lanza
 * DataValidationException (fecha/monto irrecuperables), Spring Batch omite
 * el registro para no detener el Job completo, y este listener deja evidencia
 * en la tabla transaccion_anomalia con el motivo exacto de la excepción,
 * en vez de perder el dato silenciosamente.
 */
public class TransaccionSkipListener implements SkipListener<TransaccionRaw, cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionProcesada> {

    private static final Logger log = LoggerFactory.getLogger(TransaccionSkipListener.class);

    private final JdbcTemplate jdbcTemplate;

    public TransaccionSkipListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void onSkipInProcess(TransaccionRaw item, Throwable t) {
        log.error("Registro omitido (skip) en procesamiento: {} - motivo: {}", item, t.getMessage());
        jdbcTemplate.update(
                "INSERT INTO transaccion_error_lectura (id_origen, fecha_origen, monto_origen, tipo_origen, motivo, fecha_deteccion) " +
                        "VALUES (?, ?, ?, ?, ?, ?)",
                item.getId(), item.getFecha(), item.getMonto(), item.getTipo(), "SKIP: " + t.getMessage(), LocalDate.now());
    }

    @Override
    public void onSkipInRead(Throwable t) {
        log.error("Registro omitido (skip) durante la lectura del CSV - motivo: {}", t.getMessage());
    }

    @Override
    public void onSkipInWrite(cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionProcesada item, Throwable t) {
        log.error("Registro omitido (skip) durante la escritura: {} - motivo: {}", item, t.getMessage());
    }
}
