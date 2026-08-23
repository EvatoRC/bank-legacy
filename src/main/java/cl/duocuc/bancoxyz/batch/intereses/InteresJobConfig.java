package cl.duocuc.bancoxyz.batch.intereses;

import cl.duocuc.bancoxyz.batch.common.decider.CalidadDatosDecider;
import cl.duocuc.bancoxyz.batch.common.listener.JobLoggingListener;
import cl.duocuc.bancoxyz.batch.common.listener.PerformanceStepListener;
import cl.duocuc.bancoxyz.batch.common.policy.DatosInconsistentesSkipPolicy;
import cl.duocuc.bancoxyz.batch.intereses.model.CuentaInteresProcesada;
import cl.duocuc.bancoxyz.batch.intereses.model.CuentaInteresRaw;
import cl.duocuc.bancoxyz.batch.intereses.processor.InteresItemProcessor;
import cl.duocuc.bancoxyz.batch.intereses.processor.InteresSkipListener;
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
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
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
 * JOB 2 - Cálculo de Intereses Mensuales.
 */
@Configuration
public class InteresJobConfig {

    private static final Logger log = LoggerFactory.getLogger(InteresJobConfig.class);

    @Value("${app.batch.chunk-size:5}")
    private int chunkSize;

    @Value("${app.batch.skip-limit:20}")
    private int skipLimit;

    // Ver TransaccionJobConfig: misma idea de "control de finalización" aplicada acá
    // (continuación Semana 2), para que la política de calidad de datos no exista solo
    // en el Job 1 sino en los tres procesos de negocio.
    @Value("${app.batch.umbral-alerta-calidad:0.3}")
    private double umbralAlertaCalidad;

    @Bean
    public FlatFileItemReader<CuentaInteresRaw> interesItemReader() {
        return new FlatFileItemReaderBuilder<CuentaInteresRaw>()
                .name("interesItemReader")
                .resource(new ClassPathResource("data/intereses.csv"))
                .linesToSkip(1)
                .delimited()
                .names("cuentaId", "nombre", "saldo", "edad", "tipo")
                .targetType(CuentaInteresRaw.class)
                .strict(true)
                .build();
    }

    // Ver TransaccionJobConfig para el detalle de por qué es necesario este wrapper
    // al paralelizar el Step con múltiples hilos.
    @Bean
    public SynchronizedItemStreamReader<CuentaInteresRaw> interesItemReaderSincronizado(
            FlatFileItemReader<CuentaInteresRaw> interesItemReader) {
        SynchronizedItemStreamReader<CuentaInteresRaw> reader = new SynchronizedItemStreamReader<>();
        reader.setDelegate(interesItemReader);
        return reader;
    }

    @Bean
    public JdbcBatchItemWriter<CuentaInteresProcesada> cuentaInteresWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<CuentaInteresProcesada>()
                .dataSource(dataSource)
                .sql("INSERT INTO cuenta_interes (cuenta_id, nombre, saldo_inicial, edad, tipo, tasa_aplicada, saldo_final, fecha_calculo) " +
                        "VALUES (:cuentaId, :nombre, :saldoInicial, :edad, :tipo, :tasaAplicada, :saldoFinal, CURRENT_DATE)")
                .beanMapped()
                .build();
    }

    @Bean
    public Step stepCalcularIntereses(JobRepository jobRepository,
                                       PlatformTransactionManager transactionManager,
                                       ItemStreamReader<CuentaInteresRaw> interesItemReaderSincronizado,
                                       InteresItemProcessor interesItemProcessor,
                                       JdbcBatchItemWriter<CuentaInteresProcesada> cuentaInteresWriter,
                                       JdbcTemplate jdbcTemplate,
                                       @Qualifier("batchTaskExecutor") TaskExecutor batchTaskExecutor) {

        RetryPolicy retryPolicy = new SimpleRetryPolicy(3, Map.of(TransientDataAccessException.class, true));
        BackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();

        return new StepBuilder("stepCalcularIntereses", jobRepository)
                .<CuentaInteresRaw, CuentaInteresProcesada>chunk(chunkSize, transactionManager)
                .reader(interesItemReaderSincronizado)
                .processor(interesItemProcessor)
                .writer(cuentaInteresWriter)
                .faultTolerant()
                .retryPolicy(retryPolicy)
                .backOffPolicy(backOffPolicy)
                .skipPolicy(new DatosInconsistentesSkipPolicy(skipLimit))
                .listener(new InteresSkipListener(jdbcTemplate))
                .listener(new PerformanceStepListener()) // logs de rendimiento (duración, throughput, memoria)
                .taskExecutor(batchTaskExecutor) // escalado: 3 hilos en paralelo
                .build();
    }

    /**
     * Step de alerta (mismo patrón que Job 1): se ejecuta solo cuando el decider detecta
     * que la proporción de registros omitidos en stepCalcularIntereses superó el umbral de
     * calidad crítica. No detiene el Job, pero deja evidencia explícita del problema antes
     * de que el resumen de intereses se dé por confiable.
     */
    @Bean
    public Step stepAlertaCalidadIntereses(JobRepository jobRepository,
                                            PlatformTransactionManager transactionManager) {
        Tasklet alertaTasklet = (contribution, chunkContext) -> {
            log.warn("¡¡¡ ALERTA DE CALIDAD DE DATOS !!! El Step stepCalcularIntereses omitió una " +
                    "proporción de registros por encima del umbral configurado ({}). Revisar el archivo " +
                    "intereses.csv de origen antes de confiar en el resumen generado.", umbralAlertaCalidad);
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepAlertaCalidadIntereses", jobRepository)
                .tasklet(alertaTasklet, transactionManager)
                .build();
    }

    @Bean
    public Step stepResumenIntereses(JobRepository jobRepository,
                                      PlatformTransactionManager transactionManager,
                                      JdbcTemplate jdbcTemplate) {
        Tasklet resumenTasklet = (contribution, chunkContext) -> {
            List<Map<String, Object>> porTipo = jdbcTemplate.queryForList(
                    "SELECT tipo, COUNT(*) AS cantidad, COALESCE(SUM(saldo_final),0) AS saldo_total " +
                            "FROM cuenta_interes GROUP BY tipo");
            long anomalias = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM interes_anomalia", Long.class);

            log.info("###################################################################");
            log.info("# RESUMEN CÁLCULO DE INTERESES MENSUALES");
            porTipo.forEach(fila -> log.info("#   Tipo {}: {} cuentas, saldo final total {}",
                    fila.get("tipo"), fila.get("cantidad"), fila.get("saldo_total")));
            log.info("# Cuentas con datos inconsistentes (omitidas): {}", anomalias);
            log.info("###################################################################");

            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepResumenIntereses", jobRepository)
                .tasklet(resumenTasklet, transactionManager)
                .build();
    }

    @Bean
    public Step stepLimpiezaIntereses(JobRepository jobRepository,
                                      PlatformTransactionManager transactionManager,
                                      JdbcTemplate jdbcTemplate) {
        Tasklet limpiezaTasklet = (contribution, chunkContext) -> {
            jdbcTemplate.execute("DELETE FROM interes_anomalia");
            jdbcTemplate.execute("DELETE FROM cuenta_interes");
            log.info(">>> Limpieza previa completada: tablas del Job 2 vaciadas para una corrida idempotente.");
            return org.springframework.batch.repeat.RepeatStatus.FINISHED;
        };

        return new StepBuilder("stepLimpiezaIntereses", jobRepository)
                .tasklet(limpiezaTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job jobCalculoInteresesMensuales(JobRepository jobRepository,
                                             Step stepLimpiezaIntereses,
                                             Step stepCalcularIntereses,
                                             Step stepAlertaCalidadIntereses,
                                             Step stepResumenIntereses) {

        CalidadDatosDecider decider = new CalidadDatosDecider(
                "stepCalcularIntereses", skipLimit, umbralAlertaCalidad);

        return new JobBuilder("jobCalculoInteresesMensuales", jobRepository)
                .incrementer(new RunIdIncrementer())
                .listener(new JobLoggingListener("Cálculo de Intereses Mensuales"))
                .start(stepLimpiezaIntereses)
                .next(stepCalcularIntereses)
                .next(decider)
                    .on("CALIDAD_CRITICA").to(stepAlertaCalidadIntereses)
                        .next(stepResumenIntereses)
                .from(decider)
                    .on("*").to(stepResumenIntereses)
                .end()
                .build();
    }
}
