package cl.duoc.vidasalud.report.dto;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

public class ReportDtos {

    public record KpisResponse(
            String range,
            long atencionesPorHora,
            double tiempoEsperaPromedioMinutos,
            long enEspera,
            long enAtencion
    ) {}

    public record PrestacionDemandaResponse(
            String prestacion,
            long totalAtenciones
    ) {}

    public record TopServiciosResponse(
            String range,
            List<PrestacionDemandaResponse> prestaciones
    ) {}

    public record BoxResponse(
            Long boxId,
            boolean ocupado,
            Long atencionId,
            String prestacion,
            LocalDateTime actualizadoEn
    ) {}

    public record OcupacionBoxesResponse(
            long totalBoxes,
            long ocupados,
            long libres,
            List<BoxResponse> boxes
    ) {}

    public record DltResumenResponse(
            long totalFallidos,
            Map<String, Long> fallidosPorTopico,
            String ultimoError
    ) {}
}
