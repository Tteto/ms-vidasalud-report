package cl.duoc.vidasalud.report.service;

import cl.duoc.vidasalud.report.dto.ReportDtos.KpisResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.TopServiciosResponse;
import cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;

class ReportServiceTest {

    private final IndicadoresService indicadores = new IndicadoresService();
    private final ReportService service = new ReportService(indicadores);

    @Test
    void devuelveKpisConElRangoSolicitado() {
        KpisResponse kpis = service.obtenerKpis("last24h");

        assertThat(kpis.range()).isEqualTo("last24h");
        assertThat(kpis.atencionesPorHora()).isZero();
    }

    @Test
    void elTopDeServiciosSaleDeLosEventosConsumidos() {
        indicadores.registrarEventoAtencion(new AtencionEventoDTO(
                "ev-1", 1L, "pac-1", "Consulta general", 2L, "SOLICITADA",
                LocalDateTime.now(), LocalDateTime.now()));

        TopServiciosResponse top = service.obtenerTopServicios("last7d");

        assertThat(top.prestaciones()).hasSize(1);
        assertThat(top.prestaciones().get(0).prestacion()).isEqualTo("Consulta general");
    }
}
