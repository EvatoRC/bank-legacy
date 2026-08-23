package cl.duocuc.bancoxyz.batch.transacciones.model;

/**
 * representa una fila cruda de transacciones.csv, tal cual llega del sistema legacy.
 * se mapean todos los campos como String a propósito así el ItemReader nunca falla
 * por un formato inválido; la validación/parseo real ocurre en el ItemProcessor,
 * que es donde se decide si el dato se corrige, se marca como
 * anomalía o se descarta (skip).
 */
public class TransaccionRaw {

    private String id;
    private String fecha;
    private String monto;
    private String tipo;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getFecha() {
        return fecha;
    }

    public void setFecha(String fecha) {
        this.fecha = fecha;
    }

    public String getMonto() {
        return monto;
    }

    public void setMonto(String monto) {
        this.monto = monto;
    }

    public String getTipo() {
        return tipo;
    }

    public void setTipo(String tipo) {
        this.tipo = tipo;
    }

    @Override
    public String toString() {
        return "TransaccionRaw{id=%s, fecha=%s, monto=%s, tipo=%s}".formatted(id, fecha, monto, tipo);
    }
}
