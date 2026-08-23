package cl.duocuc.bancoxyz.batch.transacciones;

import cl.duocuc.bancoxyz.batch.common.exception.DataValidationException;
import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionProcesada;
import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionRaw;
import cl.duocuc.bancoxyz.batch.transacciones.processor.TransaccionItemProcessor;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TransaccionItemProcessorTest {

    private TransaccionRaw raw(String id, String fecha, String monto, String tipo) {
        TransaccionRaw r = new TransaccionRaw();
        r.setId(id);
        r.setFecha(fecha);
        r.setMonto(monto);
        r.setTipo(tipo);
        return r;
    }

    @Test
    void normalizaFechaConFormatoLegacy() {
        TransaccionItemProcessor processor = new TransaccionItemProcessor();
        TransaccionProcesada resultado = processor.process(raw("1", "2024/01/15", "1000", "debito"));

        assertThat(resultado).isNotNull();
        assertThat(resultado.getFecha().toString()).isEqualTo("2024-01-15");
        assertThat(resultado.isAnomalia()).isFalse();
    }

    @Test
    void marcaComoAnomaliaMontoNegativoSinDescartarlo() {
        TransaccionItemProcessor processor = new TransaccionItemProcessor();
        TransaccionProcesada resultado = processor.process(raw("3", "2024-01-03", "-200", "debito"));

        assertThat(resultado).isNotNull();
        assertThat(resultado.isAnomalia()).isTrue();
        assertThat(resultado.getMotivoAnomalia()).contains("Monto negativo");
    }

    @Test
    void filtraRegistrosDuplicados() {
        TransaccionItemProcessor processor = new TransaccionItemProcessor();
        TransaccionProcesada primero = processor.process(raw("6", "2024-01-05", "700", "debito"));
        TransaccionProcesada duplicado = processor.process(raw("8", "2024-01-05", "700", "debito"));

        assertThat(primero).isNotNull();
        assertThat(duplicado).isNull();
    }

    @Test
    void lanzaExcepcionDeValidacionParaFechaIrrecuperable() {
        TransaccionItemProcessor processor = new TransaccionItemProcessor();

        assertThatThrownBy(() -> processor.process(raw("9", "15-ENERO-2024", "1000", "debito")))
                .isInstanceOf(DataValidationException.class);
    }
}
