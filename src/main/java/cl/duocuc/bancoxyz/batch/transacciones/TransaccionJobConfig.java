package cl.duocuc.bancoxyz.batch.transacciones;

import cl.duocuc.bancoxyz.batch.common.decider.CalidadDatosDecider;
import cl.duocuc.bancoxyz.batch.common.listener.JobLoggingListener;
import cl.duocuc.bancoxyz.batch.common.listener.PerformanceStepListener;
import cl.duocuc.bancoxyz.batch.common.policy.DatosInconsistentesSkipPolicy;
import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionProcesada;
import cl.duocuc.bancoxyz.batch.transacciones.model.TransaccionRaw;
import cl.duocuc.bancoxyz.batch.transacciones.processor.TransaccionItemProcessor;
import cl.duocuc.bancoxyz.batch.transacciones.processor.TransaccionSkipListener;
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
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/**
 * JOB 1 - Reporte de Transacciones Diarias.
 *
 * Step 1 (chunk, paralelo con 3 hilos): lee transacciones.csv -> valida/normaliza ->
 * separa registros válidos de anómalos y los persiste en tablas distintas
 * (transaccion / transaccion_anomalia).
 * Decider: revisa qué tan sucio venía el archivo (skipCount del Step 1) y decide si
 * el flujo pasa por un Step de alerta antes de continuar.
 * Step 2 (tasklet): calcula el resumen del día (totales, cantidad de anomalías) y lo
 * deja tanto en la tabla resumen_transaccion_diaria como impreso en consola.
 */
@Configuration
public class TransaccionJobConfig {

    private static final Logger log = LoggerFactory.getLogger(TransaccionJobConfig.class);

    @Value("${app.batch.chunk-size:5}")
    private int chunkSize;

    @Value("${app.batch.skip-limit:20}")
    private int skipLimit;

    // Proporción del skip-limit a partir de la cual se considera que la calidad del
    // archivo de origen es crítica y el Job debe pasar por el Step de alerta.
    @Value("${app.batch.umbral-alerta-calidad:0.3}")
    private double umbralAlertaCalidad;

    @Bean
    public FlatFileItemReader<TransaccionRaw> transaccionItemReader() {
        return new FlatFileItemReaderBuilder<TransaccionRaw>()
                .name("transaccionItemReader")
                .resource(new ClassPathResource("data/transacciones.csv"))
                .linesToSkip(1) // encabezado del CSV
                .delimited()
                .names("id", "fecha", "monto", "tipo")
                .targetType(TransaccionRaw.class)
                .strict(true)
                .build();
    }

    /**
     * FlatFileItemReader no es thread-safe (mantiene el puntero de lectura como
     * estado interno). Al paralelizar el Step con 3 hilos, hay que envolverlo en
     * SynchronizedItemStreamReader para que cada línea del CSV se entregue a un
     * único hilo de forma segura, sin lecturas duplicadas ni corruptas.
     */
    @Bean
    public SynchronizedItemStreamReader<TransaccionRaw> transaccionItemReaderSincronizado(
            FlatFileItemReader<TransaccionRaw> transaccionItemReader) {
        SynchronizedItemStreamReader<TransaccionRaw> reader = new SynchronizedItemStreamReader<>();
        reader.setDelegate(transaccionItemReader);
        return reader;
    }

    @Bean
    public JdbcBatchItemWriter<TransaccionProcesada> transaccionValidaWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<TransaccionProcesada>()
                .dataSource(dataSource)
                .sql("INSERT INTO transaccion (id, fecha, monto, tipo) VALUES (:id, :fecha, :monto, :tipo)")
                .beanMapped()
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<TransaccionProcesada> transaccionAnomaliaWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<TransaccionProcesada>()
                .dataSource(dataSource)
                .sql("INSERT INTO transaccion_anomalia (id_origen, fecha_origen, monto_origen, tipo_origen, motivo, fecha_deteccion) " +
                        "VALUES (:id, :fecha, :monto, :tipo, :motivoAnomalia, CURRENT_DATE)")
                .beanMapped()
                .build();
    }

    /**
     * Clasifica cada TransaccionProcesada hacia el writer correspondiente:
     * si es anómala, va a la tabla de auditoría; si no, a la tabla oficial.
     * Esto materializa la regla de negocio "transformar/manejar los errores en los datos"
     * sin descartar información: todo queda persistido y trazable.
     */
    @Bean
    public ItemWriter<TransaccionProcesada> transaccionCompositeWriter(
            JdbcBatchItemWriter<TransaccionProcesada> transaccionValidaWriter,
            JdbcBatchItemWriter<TransaccionProcesada> transaccionAnomaliaWriter) {

        Classifier<TransaccionProcesada, ItemWriter<? super TransaccionProcesada>> classifier =
                item -> item.isAnomalia() ? transaccionAnomaliaWriter : transaccionValidaWriter;

        ClassifierCompositeItemWriter<TransaccionProcesada> compositeWriter = new ClassifierCompositeItemWriter<>();
        compositeWriter.setClassifier(classifier);
        return compositeWriter;
    }

    @Bean
    public Step stepProcesarTransacciones(JobRepository jobRepository,
                                           PlatformTransactionManager transactionManager,
                                           ItemStreamReader<TransaccionRaw> transaccionItemReaderSincronizado,
                                           TransaccionItemProcessor transaccionItemProcessor,
                                           ItemWriter<TransaccionProcesada> transaccionCompositeWriter,
                                           JdbcTemplate jdbcTemplate,
                                           @Qualifier("batchTaskExecutor") TaskExecutor batchTaskExecutor) {

        // Política de reintento: ante errores TRANSITORIOS de BD (timeout de conexión,
        // deadlock momentáneo) se reintenta hasta 3 veces con backoff exponencial antes
        // de rendirse. TransientDataAccessException es la superclase real que Spring
        // lanza para ese tipo de fallos (a diferencia de una excepción que ningún
        // componente del sistema llega a lanzar). No aplica a errores de dato: esos
        // son "skip", no "retry" - reintentar un dato corrupto no lo arregla.
        RetryPolicy retryPolicy = new SimpleRetryPolicy(3, Map.of(TransientDataAccessException.class, true));
        BackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();

        return new StepBuilder("stepProcesarTransacciones", jobRepository)
                .<TransaccionRaw, TransaccionProcesada>chunk(chunkSize, transactionManager)
                .reader(transaccionItemReaderSincronizado)
                .processor(transaccionItemProcessor)
                .writer(transaccionCompositeWriter)
                .faultTolerant()
                .retryPolicy(retryPolicy)
                .backOffPolicy(backOffPolicy)
                .skipPolicy(new DatosInconsistentesSkipPolicy(skipLimit))
                .listener(new TransaccionSkipListener(jdbcTemplate))
                .listener(new PerformanceStepListener()) // logs de rendimiento (duración, throughput, memoria)
                .taskExecutor(batchTaskExecutor) // escalado: 3 hilos en paralelo (ver BatchThreadingConfig)
                .build();
    }

    /**
     * Step de alerta: se ejecuta SOLO cuando el decider detecta que la proporción de
     * registros omitidos superó el umbral de calidad crítica. No detiene el Job (el
     * resumen igual se genera después), pero deja evidencia explícita de que el
     * archivo de origen llegó con una tasa de errores anormal, para que alguien lo
     * revise en el sistema legado que lo produjo.
     */
    @Bean
    public Step stepAlertaCalidadTransacciones(JobRepository jobRepository,
                                                PlatformTransactionManager transactionManager) {
        Tasklet alertaTasklet = (contribution, chunkContext) -> {
            log.warn("¡¡¡ ALERTA DE CALIDAD DE DATOS !!! El Step stepProcesarTransacciones omitió una " +
                    "proporción de registros por encima del umbral configurado ({}). Revisar el archivo " +
                    "transacciones.csv de origen antes de confiar en el resumen generado.", umbralAlertaCalidad);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepAlertaCalidadTransacciones", jobRepository)
                .tasklet(alertaTasklet, transactionManager)
                .build();
    }

    @Bean
    public Step stepResumenTransacciones(JobRepository jobRepository,
                                          PlatformTransactionManager transactionManager,
                                          JdbcTemplate jdbcTemplate) {
        Tasklet resumenTasklet = (contribution, chunkContext) -> {
            List<Map<String, Object>> validas = jdbcTemplate.queryForList(
                    "SELECT COUNT(*) AS total, COALESCE(SUM(monto),0) AS suma FROM transaccion");
            long totalAnomalias = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM transaccion_anomalia", Long.class);
            long totalErroresLectura = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM transaccion_error_lectura", Long.class);

            long totalValidas = ((Number) validas.get(0).get("total")).longValue();
            BigDecimal sumaMontos = (BigDecimal) validas.get(0).get("suma");

            jdbcTemplate.update(
                    "INSERT INTO resumen_transaccion_diaria (fecha_proceso, total_transacciones_validas, monto_total, total_anomalias) " +
                            "VALUES (?, ?, ?, ?)",
                    LocalDate.now(), totalValidas, sumaMontos, totalAnomalias);

            log.info("###################################################################");
            log.info("# RESUMEN REPORTE DE TRANSACCIONES DIARIAS");
            log.info("# Transacciones válidas         : {}", totalValidas);
            log.info("# Monto total procesado         : {}", sumaMontos);
            log.info("# Anomalías detectadas (monto/tipo) : {}", totalAnomalias);
            log.info("# Registros omitidos (formato irrecuperable): {}", totalErroresLectura);
            log.info("###################################################################");

            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepResumenTransacciones", jobRepository)
                .tasklet(resumenTasklet, transactionManager)
                .build();
    }

    @Bean
    public Step stepLimpiezaTransacciones(JobRepository jobRepository,
                                          PlatformTransactionManager transactionManager,
                                          JdbcTemplate jdbcTemplate) {
        Tasklet limpiezaTasklet = (contribution, chunkContext) -> {
            jdbcTemplate.execute("DELETE FROM resumen_transaccion_diaria");
            jdbcTemplate.execute("DELETE FROM transaccion_error_lectura");
            jdbcTemplate.execute("DELETE FROM transaccion_anomalia");
            jdbcTemplate.execute("DELETE FROM transaccion");
            log.info(">>> Limpieza previa completada: tablas del Job 1 vaciadas para una corrida idempotente.");
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepLimpiezaTransacciones", jobRepository)
                .tasklet(limpiezaTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job jobReporteTransaccionesDiarias(JobRepository jobRepository,
                                               Step stepLimpiezaTransacciones,
                                               Step stepProcesarTransacciones,
                                               Step stepAlertaCalidadTransacciones,
                                               Step stepResumenTransacciones) {

        // Control de finalización (JobExecutionDecider): después de procesar, el Job
        // no va directo al resumen - primero evalúa qué tan confiables fueron los datos.
        // Si la calidad fue crítica, se desvía por el Step de alerta; en cualquier otro
        // caso (sin incidencias o con alertas menores) sigue directo al resumen.
        CalidadDatosDecider decider = new CalidadDatosDecider(
                "stepProcesarTransacciones", skipLimit, umbralAlertaCalidad);

        return new JobBuilder("jobReporteTransaccionesDiarias", jobRepository)
                .incrementer(new RunIdIncrementer())
                .listener(new JobLoggingListener("Reporte de Transacciones Diarias"))
                .start(stepLimpiezaTransacciones)
                .next(stepProcesarTransacciones)
                .next(decider)
                    .on("CALIDAD_CRITICA").to(stepAlertaCalidadTransacciones)
                        .next(stepResumenTransacciones)
                .from(decider)
                    .on("*").to(stepResumenTransacciones)
                .end()
                .build();
    }
}
