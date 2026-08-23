package cl.duocuc.bancoxyz.batch.intereses.processor;

import cl.duocuc.bancoxyz.batch.intereses.model.CuentaInteresProcesada;
import cl.duocuc.bancoxyz.batch.intereses.model.CuentaInteresRaw;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDate;

public class InteresSkipListener implements SkipListener<CuentaInteresRaw, CuentaInteresProcesada> {

    private static final Logger log = LoggerFactory.getLogger(InteresSkipListener.class);

    private final JdbcTemplate jdbcTemplate;

    public InteresSkipListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void onSkipInProcess(CuentaInteresRaw item, Throwable t) {
        log.error("Cuenta omitida (skip) en cálculo de interés: {} - motivo: {}", item, t.getMessage());
        jdbcTemplate.update(
                "INSERT INTO interes_anomalia (cuenta_id_origen, nombre_origen, saldo_origen, edad_origen, tipo_origen, motivo, fecha_deteccion) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                item.getCuentaId(), item.getNombre(), item.getSaldo(), item.getEdad(), item.getTipo(),
                "SKIP: " + t.getMessage(), LocalDate.now());
    }

    @Override
    public void onSkipInRead(Throwable t) {
        log.error("Registro omitido (skip) durante la lectura de intereses.csv - motivo: {}", t.getMessage());
    }

    @Override
    public void onSkipInWrite(CuentaInteresProcesada item, Throwable t) {
        log.error("Registro omitido (skip) durante la escritura: {} - motivo: {}", item, t.getMessage());
    }
}
