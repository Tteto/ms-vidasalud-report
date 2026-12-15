package cl.duoc.vidasalud.report.service;

import cl.duoc.vidasalud.report.dto.ReportDtos.DltResumenResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.KpisResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.OcupacionBoxesResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.TopServiciosResponse;
import org.springframework.stereotype.Service;

@Service
public class ReportService {

    private static final int TOP_PRESTACIONES = 5;

    private final IndicadoresService indicadores;

    public ReportService(IndicadoresService indicadores) {
        this.indicadores = indicadores;
    }

    public KpisResponse obtenerKpis(String range) {
        return indicadores.kpis(range);
    }

    public TopServiciosResponse obtenerTopServicios(String range) {
        return new TopServiciosResponse(range, indicadores.topPrestaciones(TOP_PRESTACIONES));
    }

    public OcupacionBoxesResponse obtenerOcupacionBoxes() {
        return indicadores.ocupacionBoxes();
    }

    public DltResumenResponse obtenerResumenDlt() {
        return indicadores.resumenDlt();
    }
}
