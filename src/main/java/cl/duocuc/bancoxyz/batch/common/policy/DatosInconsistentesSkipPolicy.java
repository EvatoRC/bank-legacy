package cl.duocuc.bancoxyz.batch.common.policy;

import cl.duocuc.bancoxyz.batch.common.exception.DataValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.step.skip.SkipLimitExceededException;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.batch.item.file.FlatFileParseException;


public class DatosInconsistentesSkipPolicy implements SkipPolicy {

    private static final Logger log = LoggerFactory.getLogger(DatosInconsistentesSkipPolicy.class);

    private final int skipLimit;

    public DatosInconsistentesSkipPolicy(int skipLimit) {
        this.skipLimit = skipLimit;
    }

    @Override
    public boolean shouldSkip(Throwable t, long skipCount) throws SkipLimitExceededException {
        boolean esErrorDeDato = t instanceof DataValidationException
                || t instanceof FlatFileParseException;

        if (!esErrorDeDato) {
            log.error("Excepción NO omitible detectada (no es un error de dato): {}. El Step se detendrá.",
                    t.toString());
            return false;
        }

        if (skipCount >= skipLimit) {
            log.error("Se alcanzó el límite de omisiones permitidas ({}). El Step se detendrá.", skipLimit);
            throw new SkipLimitExceededException(skipLimit, t);
        }

        log.warn("Registro omitido ({}/{}) por error de dato: {}", skipCount + 1, skipLimit, t.getMessage());
        return true;
    }
}
