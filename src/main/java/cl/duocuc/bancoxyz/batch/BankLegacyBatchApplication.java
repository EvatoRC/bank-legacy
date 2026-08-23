package cl.duocuc.bancoxyz.batch;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.batch.BatchAutoConfiguration;

/**
 * Punto de entrada de la aplicación batch del Banco XYZ.
 *
 * el proyecto expone tres Jobs de Spring Batch, uno por cada proceso legacy a modernizar:
 *   - jobReporteTransaccionesDiarias
 *   - jobCalculoInteresesMensuales
 *   - jobGeneracionEstadosCuentaAnuales
 */
@SpringBootApplication
public class BankLegacyBatchApplication {

    public static void main(String[] args) {
        SpringApplication.run(BankLegacyBatchApplication.class, args);
    }
}
