package cl.duocuc.bancoxyz.batch.common.decider;

import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.job.flow.FlowExecutionStatus;
import org.springframework.batch.core.job.flow.JobExecutionDecider;


public class CalidadDatosDecider implements JobExecutionDecider {

    private final String nombreStep;
    private final int skipLimit;
    private final double umbralAlertaProporcion;

    public CalidadDatosDecider(String nombreStep, int skipLimit, double umbralAlertaProporcion) {
        this.nombreStep = nombreStep;
        this.skipLimit = skipLimit;
        this.umbralAlertaProporcion = umbralAlertaProporcion;
    }

    @Override
    public FlowExecutionStatus decide(JobExecution jobExecution, StepExecution stepExecution) {
        long skipCount = jobExecution.getStepExecutions().stream()
                .filter(se -> se.getStepName().equals(nombreStep))
                .mapToLong(StepExecution::getSkipCount)
                .max()
                .orElse(0);

        if (skipCount == 0) {
            return new FlowExecutionStatus("SIN_INCIDENCIAS");
        }

        double proporcion = skipLimit == 0 ? 1.0 : (double) skipCount / skipLimit;
        if (proporcion >= umbralAlertaProporcion) {
            return new FlowExecutionStatus("CALIDAD_CRITICA");
        }

        return new FlowExecutionStatus("CON_ALERTAS");
    }
}
