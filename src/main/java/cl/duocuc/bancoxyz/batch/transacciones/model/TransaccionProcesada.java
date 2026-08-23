package cl.duocuc.bancoxyz.batch.transacciones.model;

import java.math.BigDecimal;
import java.time.LocalDate;

/**
 * transacción ya normalizada por el ItemProcessor: fecha en formato ISO,
 * monto como BigDecimal, y marca de anomalía cuando el registro es "raro"
 * (monto <= 0 o tipo no reconocido) pero aun así se pudo parsear.
 */
public class TransaccionProcesada {

    private Long id;
    private LocalDate fecha;
    private BigDecimal monto;
    private String tipo;
    private boolean anomalia;
    private String motivoAnomalia;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public LocalDate getFecha() {
        return fecha;
    }

    public void setFecha(LocalDate fecha) {
        this.fecha = fecha;
    }

    public BigDecimal getMonto() {
        return monto;
    }

    public void setMonto(BigDecimal monto) {
        this.monto = monto;
    }

    public String getTipo() {
        return tipo;
    }

    public void setTipo(String tipo) {
        this.tipo = tipo;
    }

    public boolean isAnomalia() {
        return anomalia;
    }

    public void setAnomalia(boolean anomalia) {
        this.anomalia = anomalia;
    }

    public String getMotivoAnomalia() {
        return motivoAnomalia;
    }

    public void setMotivoAnomalia(String motivoAnomalia) {
        this.motivoAnomalia = motivoAnomalia;
    }
}
