package cl.duoc.vidasalud.report.entity;

import cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDateTime;

@Entity
@Table(name = "REPORTE_EVENTOS")
public class ReporteEvento {

    @Id
    @Column(length = 64)
    private String eventoId;

    private Long atencionId;
    private String pacienteId;
    private String prestacion;
    private Long boxId;

    @Column(length = 20)
    private String estado;

    private LocalDateTime fechaAtencion;
    private LocalDateTime ocurridoEn;

    protected ReporteEvento() {
    }

    public ReporteEvento(AtencionEventoDTO e) {
        this.eventoId = e.eventoId();
        this.atencionId = e.atencionId();
        this.pacienteId = e.pacienteId();
        this.prestacion = e.prestacion();
        this.boxId = e.boxId();
        this.estado = e.estado();
        this.fechaAtencion = e.fechaAtencion();
        this.ocurridoEn = e.ocurridoEn();
    }

    public AtencionEventoDTO aEvento() {
        return new AtencionEventoDTO(eventoId, atencionId, pacienteId, prestacion, boxId,
                estado, fechaAtencion, ocurridoEn);
    }
}
