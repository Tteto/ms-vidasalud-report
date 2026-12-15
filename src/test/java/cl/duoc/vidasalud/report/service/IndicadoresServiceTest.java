package cl.duoc.vidasalud.report.service;

import cl.duoc.vidasalud.report.dto.ReportDtos.KpisResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.OcupacionBoxesResponse;
import cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO;
import cl.duoc.vidasalud.report.kafka.dto.EstadoBoxDTO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndicadoresServiceTest {

    private static final ZoneId ZONA = ZoneId.of("America/Santiago");
    private static final LocalDateTime AHORA = LocalDateTime.of(2026, 12, 1, 10, 0);

    private IndicadoresService service;

    @BeforeEach
    void setUp() {
        Clock reloj = Clock.fixed(AHORA.atZone(ZONA).toInstant(), ZONA);
        service = new IndicadoresService(reloj);
    }

    private AtencionEventoDTO evento(String id, long atencion, String estado, LocalDateTime cuando) {
        return new AtencionEventoDTO(id, atencion, "pac-" + atencion, "Consulta general", 3L, estado, AHORA, cuando);
    }

    @Test
    void calculaEsperaPromedioYAtencionesCerradasEnLaUltimaHora() {
        service.registrarEventoAtencion(evento("e1", 1, "SOLICITADA", AHORA.minusMinutes(50)));
        service.registrarEventoAtencion(evento("e2", 1, "EN_ESPERA", AHORA.minusMinutes(40)));
        service.registrarEventoAtencion(evento("e3", 1, "EN_ATENCION", AHORA.minusMinutes(30)));
        service.registrarEventoAtencion(evento("e4", 1, "CERRADA", AHORA.minusMinutes(10)));
        service.registrarEventoAtencion(evento("e5", 2, "EN_ESPERA", AHORA.minusMinutes(5)));

        KpisResponse kpis = service.kpis("last24h");

        assertThat(kpis.atencionesPorHora()).isEqualTo(1);
        assertThat(kpis.tiempoEsperaPromedioMinutos()).isEqualTo(10.0);
        assertThat(kpis.enEspera()).isEqualTo(1);
        assertThat(kpis.enAtencion()).isZero();
    }

    @Test
    void unEventoRepetidoNoSeCuentaDosVeces() {
        AtencionEventoDTO e = evento("e1", 1, "SOLICITADA", AHORA);

        assertThat(service.registrarEventoAtencion(e)).isTrue();
        assertThat(service.registrarEventoAtencion(e)).isFalse();
        assertThat(service.topPrestaciones(5).get(0).totalAtenciones()).isEqualTo(1);
    }

    @Test
    void laPrestacionDePruebaLanzaErrorRecuperable() {
        AtencionEventoDTO e = new AtencionEventoDTO("e9", 9L, "pac-9",
                IndicadoresService.PRESTACION_PRUEBA_REINTENTO, 1L, "SOLICITADA", AHORA, AHORA);

        assertThatThrownBy(() -> service.registrarEventoAtencion(e))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void laOcupacionGuardaElUltimoEstadoDeCadaBox() {
        service.actualizarBox(new EstadoBoxDTO(1L, true, 10L, "Consulta general", AHORA.minusMinutes(5)));
        service.actualizarBox(new EstadoBoxDTO(2L, true, 11L, "Toma de exámenes", AHORA.minusMinutes(4)));
        service.actualizarBox(new EstadoBoxDTO(1L, false, null, null, AHORA));
        service.actualizarBox(new EstadoBoxDTO(1L, true, 10L, "Consulta general", AHORA.minusMinutes(5)));

        OcupacionBoxesResponse ocupacion = service.ocupacionBoxes();

        assertThat(ocupacion.totalBoxes()).isEqualTo(2);
        assertThat(ocupacion.ocupados()).isEqualTo(1);
        assertThat(ocupacion.libres()).isEqualTo(1);
    }

    @Test
    void cuentaLosMensajesFallidosPorTopicoDlt() {
        service.registrarMensajeFallido("vidasalud.atenciones.eventos.DLT", "Payload inválido");
        service.registrarMensajeFallido("vidasalud.atenciones.eventos.DLT", "JSON mal formado");

        assertThat(service.resumenDlt().totalFallidos()).isEqualTo(2);
        assertThat(service.resumenDlt().ultimoError()).isEqualTo("JSON mal formado");
    }
}
