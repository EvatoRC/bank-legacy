package cl.duocuc.bancoxyz.batch.common.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;


public class PerformanceStepListener implements StepExecutionListener {

    private static final Logger log = LoggerFactory.getLogger(PerformanceStepListener.class);
    private static final long MB = 1024L * 1024L;

    private long inicioMillis;
    private long memoriaUsadaAntesMb;

    @Override
    public void beforeStep(StepExecution stepExecution) {
        // Fuerza al recolector de basura a correr antes de medir, para que la lectura
        // de memoria "antes" no arrastre basura de un Step previo y distorsione el delta.
        System.gc();
        inicioMillis = System.currentTimeMillis();
        memoriaUsadaAntesMb = memoriaUsadaMb();
        log.info("[PERF] Step [{}] inicia | memoria JVM en uso: {} MB de {} MB máx.",
                stepExecution.getStepName(), memoriaUsadaAntesMb, Runtime.getRuntime().maxMemory() / MB);
    }

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        long duracionMs = Math.max(1, System.currentTimeMillis() - inicioMillis);
        long memoriaUsadaDespuesMb = memoriaUsadaMb();
        long leidos = stepExecution.getReadCount();
        double throughput = leidos * 1000.0 / duracionMs;

        log.info("[PERF] Step [{}] finalizó en {} ms | leídos: {} | throughput: {} reg/seg | " +
                        "memoria JVM antes/después: {} MB / {} MB (delta {} MB)",
                stepExecution.getStepName(), duracionMs, leidos, String.format("%.1f", throughput),
                memoriaUsadaAntesMb, memoriaUsadaDespuesMb, memoriaUsadaDespuesMb - memoriaUsadaAntesMb);

        // No cambia el ExitStatus que ya trae el Step: este listener solo observa/mide,
        // la decisión de flujo (COMPLETED/FAILED/rama del decider) no le corresponde a él.
        return stepExecution.getExitStatus();
    }

    private long memoriaUsadaMb() {
        Runtime runtime = Runtime.getRuntime();
        return (runtime.totalMemory() - runtime.freeMemory()) / MB;
    }
}
