package cl.duocuc.bancoxyz.batch.cuentasanuales.processor;

import cl.duocuc.bancoxyz.batch.cuentasanuales.model.CuentaAnualProcesada;
import cl.duocuc.bancoxyz.batch.cuentasanuales.model.CuentaAnualRaw;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDate;

public class CuentaAnualSkipListener implements SkipListener<CuentaAnualRaw, CuentaAnualProcesada> {

    private static final Logger log = LoggerFactory.getLogger(CuentaAnualSkipListener.class);

    private final JdbcTemplate jdbcTemplate;

    public CuentaAnualSkipListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void onSkipInProcess(CuentaAnualRaw item, Throwable t) {
        log.error("Movimiento anual omitido (skip): {} - motivo: {}", item, t.getMessage());
        jdbcTemplate.update(
                "INSERT INTO cuenta_anual_error_lectura (cuenta_id_origen, fecha_origen, transaccion_origen, monto_origen, descripcion_origen, motivo, fecha_deteccion) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                item.getCuentaId(), item.getFecha(), item.getTransaccion(), item.getMonto(), item.getDescripcion(),
                "SKIP: " + t.getMessage(), LocalDate.now());
    }

    @Override
    public void onSkipInRead(Throwable t) {
        log.error("Registro omitido (skip) durante la lectura de cuentas_anuales.csv - motivo: {}", t.getMessage());
    }

    @Override
    public void onSkipInWrite(CuentaAnualProcesada item, Throwable t) {
        log.error("Registro omitido (skip) durante la escritura: {} - motivo: {}", item, t.getMessage());
    }
}
