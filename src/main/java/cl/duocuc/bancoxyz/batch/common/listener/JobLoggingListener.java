package cl.duocuc.bancoxyz.batch.common.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.listener.JobExecutionListenerSupport;


public class JobLoggingListener extends JobExecutionListenerSupport {

    private static final Logger log = LoggerFactory.getLogger(JobLoggingListener.class);

    private final String jobLabel;

    public JobLoggingListener(String jobLabel) {
        this.jobLabel = jobLabel;
    }

    @Override
    public void beforeJob(JobExecution jobExecution) {
        log.info("==================================================================");
        log.info(">>> INICIANDO JOB [{}] - id ejecución: {}", jobLabel, jobExecution.getId());
        log.info("==================================================================");
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        log.info("------------------------------------------------------------------");
        log.info(">>> JOB [{}] finalizado con estado: {}", jobLabel, jobExecution.getStatus());
        for (StepExecution step : jobExecution.getStepExecutions()) {
            log.info("    Step [{}] -> leídos: {} | procesados/escritos: {} | filtrados(duplicados): {} | omitidos(skip): {} | commits: {}",
                    step.getStepName(),
                    step.getReadCount(),
                    step.getWriteCount(),
                    step.getFilterCount(),
                    step.getSkipCount(),
                    step.getCommitCount());
        }
        if (jobExecution.getStatus() == BatchStatus.COMPLETED) {
            log.info(">>> RESULTADO: BUILD SUCCESS - datos persistidos correctamente.");
        } else {
            log.warn(">>> RESULTADO: el job terminó con estado {}. Revisar excepciones.", jobExecution.getStatus());
        }
        log.info("==================================================================");
    }
}
