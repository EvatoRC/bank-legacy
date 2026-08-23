package cl.duocuc.bancoxyz.batch.cuentasanuales;

import cl.duocuc.bancoxyz.batch.common.decider.CalidadDatosDecider;
import cl.duocuc.bancoxyz.batch.common.listener.JobLoggingListener;
import cl.duocuc.bancoxyz.batch.common.listener.PerformanceStepListener;
import cl.duocuc.bancoxyz.batch.common.policy.DatosInconsistentesSkipPolicy;
import cl.duocuc.bancoxyz.batch.cuentasanuales.model.CuentaAnualProcesada;
import cl.duocuc.bancoxyz.batch.cuentasanuales.model.CuentaAnualRaw;
import cl.duocuc.bancoxyz.batch.cuentasanuales.processor.CuentaAnualItemProcessor;
import cl.duocuc.bancoxyz.batch.cuentasanuales.processor.CuentaAnualSkipListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.support.RunIdIncrementer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.item.ItemStreamReader;
import org.springframework.batch.item.ItemWriter;
import org.springframework.classify.Classifier;
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.item.support.ClassifierCompositeItemWriter;
import org.springframework.batch.item.support.SynchronizedItemStreamReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.task.TaskExecutor;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.retry.RetryPolicy;
import org.springframework.retry.backoff.BackOffPolicy;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.List;
import java.util.Map;

/**
 * JOB 3 - Generación de Estados de Cuenta Anuales.
 */
@Configuration
public class CuentaAnualJobConfig {

    private static final Logger log = LoggerFactory.getLogger(CuentaAnualJobConfig.class);

    @Value("${app.batch.chunk-size:5}")
    private int chunkSize;

    @Value("${app.batch.skip-limit:20}")
    private int skipLimit;

    // Ver TransaccionJobConfig: misma idea de "control de finalización" aplicada acá
    // para que la política de calidad de datos no exista solo
    // en el Job 1 sino en los tres procesos de negocio.
    @Value("${app.batch.umbral-alerta-calidad:0.3}")
    private double umbralAlertaCalidad;

    @Bean
    public FlatFileItemReader<CuentaAnualRaw> cuentaAnualItemReader() {
        return new FlatFileItemReaderBuilder<CuentaAnualRaw>()
                .name("cuentaAnualItemReader")
                .resource(new ClassPathResource("data/cuentas_anuales.csv"))
                .linesToSkip(1)
                .delimited()
                .names("cuentaId", "fecha", "transaccion", "monto", "descripcion")
                .targetType(CuentaAnualRaw.class)
                .strict(true)
                .build();
    }

    // Ver TransaccionJobConfig para el detalle de por qué es necesario este wrapper
    // al paralelizar el Step con múltiples hilos.
    @Bean
    public SynchronizedItemStreamReader<CuentaAnualRaw> cuentaAnualItemReaderSincronizado(
            FlatFileItemReader<CuentaAnualRaw> cuentaAnualItemReader) {
        SynchronizedItemStreamReader<CuentaAnualRaw> reader = new SynchronizedItemStreamReader<>();
        reader.setDelegate(cuentaAnualItemReader);
        return reader;
    }

    @Bean
    public JdbcBatchItemWriter<CuentaAnualProcesada> cuentaAnualDetalleWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<CuentaAnualProcesada>()
                .dataSource(dataSource)
                .sql("INSERT INTO cuenta_anual_detalle (cuenta_id, fecha, transaccion, monto, descripcion) " +
                        "VALUES (:cuentaId, :fecha, :transaccion, :monto, :descripcion)")
                .beanMapped()
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<CuentaAnualProcesada> cuentaAnualAnomaliaWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<CuentaAnualProcesada>()
                .dataSource(dataSource)
                .sql("INSERT INTO cuenta_anual_anomalia (cuenta_id, fecha, transaccion, monto, descripcion, motivo, fecha_deteccion) " +
                        "VALUES (:cuentaId, :fecha, :transaccion, :monto, :descripcion, :motivoAnomalia, CURRENT_DATE)")
                .beanMapped()
                .build();
    }

    @Bean
    public ItemWriter<CuentaAnualProcesada> cuentaAnualCompositeWriter(
            JdbcBatchItemWriter<CuentaAnualProcesada> cuentaAnualDetalleWriter,
            JdbcBatchItemWriter<CuentaAnualProcesada> cuentaAnualAnomaliaWriter) {

        Classifier<CuentaAnualProcesada, ItemWriter<? super CuentaAnualProcesada>> classifier =
                item -> item.isAnomalia() ? cuentaAnualAnomaliaWriter : cuentaAnualDetalleWriter;

        ClassifierCompositeItemWriter<CuentaAnualProcesada> compositeWriter = new ClassifierCompositeItemWriter<>();
        compositeWriter.setClassifier(classifier);
        return compositeWriter;
    }

    @Bean
    public Step stepProcesarCuentasAnuales(JobRepository jobRepository,
                                            PlatformTransactionManager transactionManager,
                                            ItemStreamReader<CuentaAnualRaw> cuentaAnualItemReaderSincronizado,
                                            CuentaAnualItemProcessor cuentaAnualItemProcessor,
                                            ItemWriter<CuentaAnualProcesada> cuentaAnualCompositeWriter,
                                            JdbcTemplate jdbcTemplate,
                                            @Qualifier("batchTaskExecutor") TaskExecutor batchTaskExecutor) {

        RetryPolicy retryPolicy = new SimpleRetryPolicy(3, Map.of(TransientDataAccessException.class, true));
        BackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();

        return new StepBuilder("stepProcesarCuentasAnuales", jobRepository)
                .<CuentaAnualRaw, CuentaAnualProcesada>chunk(chunkSize, transactionManager)
                .reader(cuentaAnualItemReaderSincronizado)
                .processor(cuentaAnualItemProcessor)
                .writer(cuentaAnualCompositeWriter)
                .faultTolerant()
                .retryPolicy(retryPolicy)
                .backOffPolicy(backOffPolicy)
                .skipPolicy(new DatosInconsistentesSkipPolicy(skipLimit))
                .listener(new CuentaAnualSkipListener(jdbcTemplate))
                .listener(new PerformanceStepListener()) // logs de rendimiento (duración, throughput, memoria)
                .taskExecutor(batchTaskExecutor) // escalado: 3 hilos en paralelo
                .build();
    }

    /**
     * Step de alerta (mismo patrón que Job 1 y Job 2): se ejecuta solo cuando el decider
     * detecta que la proporción de registros omitidos en stepProcesarCuentasAnuales superó
     * el umbral de calidad crítica.
     */
    @Bean
    public Step stepAlertaCalidadCuentasAnuales(JobRepository jobRepository,
                                                 PlatformTransactionManager transactionManager) {
        Tasklet alertaTasklet = (contribution, chunkContext) -> {
            log.warn("¡¡¡ ALERTA DE CALIDAD DE DATOS !!! El Step stepProcesarCuentasAnuales omitió una " +
                    "proporción de registros por encima del umbral configurado ({}). Revisar el archivo " +
                    "cuentas_anuales.csv de origen antes de confiar en el informe de auditoría generado.",
                    umbralAlertaCalidad);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepAlertaCalidadCuentasAnuales", jobRepository)
                .tasklet(alertaTasklet, transactionManager)
                .build();
    }

    @Bean
    public Step stepResumenCuentasAnuales(JobRepository jobRepository,
                                           PlatformTransactionManager transactionManager,
                                           JdbcTemplate jdbcTemplate) {
        Tasklet resumenTasklet = (contribution, chunkContext) -> {
            jdbcTemplate.update("DELETE FROM cuenta_anual_resumen");
            jdbcTemplate.update(
                    "INSERT INTO cuenta_anual_resumen (cuenta_id, total_movimientos, saldo_neto_anual) " +
                            "SELECT cuenta_id, COUNT(*), SUM(monto) FROM cuenta_anual_detalle GROUP BY cuenta_id");

            List<Map<String, Object>> resumen = jdbcTemplate.queryForList(
                    "SELECT cuenta_id, total_movimientos, saldo_neto_anual FROM cuenta_anual_resumen ORDER BY cuenta_id");
            long anomalias = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM cuenta_anual_anomalia", Long.class);
            long errores = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM cuenta_anual_error_lectura", Long.class);

            log.info("###################################################################");
            log.info("# INFORME ANUAL DE CUENTAS (para auditoría)");
            resumen.forEach(fila -> log.info("#   Cuenta {}: {} movimientos, saldo neto anual {}",
                    fila.get("cuenta_id"), fila.get("total_movimientos"), fila.get("saldo_neto_anual")));
            log.info("# Movimientos anómalos (monto cero): {}", anomalias);
            log.info("# Registros omitidos por errores de formato: {}", errores);
            log.info("###################################################################");

            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepResumenCuentasAnuales", jobRepository)
                .tasklet(resumenTasklet, transactionManager)
                .build();
    }

    @Bean
    public Step stepLimpiezaCuentasAnuales(JobRepository jobRepository,
                                           PlatformTransactionManager transactionManager,
                                           JdbcTemplate jdbcTemplate) {
        Tasklet limpiezaTasklet = (contribution, chunkContext) -> {
            jdbcTemplate.execute("DELETE FROM cuenta_anual_resumen");
            jdbcTemplate.execute("DELETE FROM cuenta_anual_error_lectura");
            jdbcTemplate.execute("DELETE FROM cuenta_anual_anomalia");
            jdbcTemplate.execute("DELETE FROM cuenta_anual_detalle");
            log.info(">>> Limpieza previa completada: tablas del Job 3 vaciadas para una corrida idempotente.");
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepLimpiezaCuentasAnuales", jobRepository)
                .tasklet(limpiezaTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job jobGeneracionEstadosCuentaAnuales(JobRepository jobRepository,
                                                  Step stepLimpiezaCuentasAnuales,
                                                  Step stepProcesarCuentasAnuales,
                                                  Step stepAlertaCalidadCuentasAnuales,
                                                  Step stepResumenCuentasAnuales) {

        CalidadDatosDecider decider = new CalidadDatosDecider(
                "stepProcesarCuentasAnuales", skipLimit, umbralAlertaCalidad);

        return new JobBuilder("jobGeneracionEstadosCuentaAnuales", jobRepository)
                .incrementer(new RunIdIncrementer())
                .listener(new JobLoggingListener("Generación de Estados de Cuenta Anuales"))
                .start(stepLimpiezaCuentasAnuales)
                .next(stepProcesarCuentasAnuales)
                .next(decider)
                    .on("CALIDAD_CRITICA").to(stepAlertaCalidadCuentasAnuales)
                        .next(stepResumenCuentasAnuales)
                .from(decider)
                    .on("*").to(stepResumenCuentasAnuales)
                .end()
                .build();
    }
}
