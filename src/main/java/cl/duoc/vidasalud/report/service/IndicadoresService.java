package cl.duoc.vidasalud.report.service;

import cl.duoc.vidasalud.report.dto.ReportDtos.BoxResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.DltResumenResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.KpisResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.OcupacionBoxesResponse;
import cl.duoc.vidasalud.report.dto.ReportDtos.PrestacionDemandaResponse;
import cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO;
import cl.duoc.vidasalud.report.kafka.dto.EstadoBoxDTO;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

@Service
public class IndicadoresService {

    public static final String PRESTACION_PRUEBA_REINTENTO = "PRUEBA_REINTENTO";

    private final Clock reloj;

    private final Set<String> eventosProcesados = new HashSet<>();
    private final Map<Long, String> estadoActual = new HashMap<>();
    private final Map<Long, LocalDateTime> inicioEspera = new HashMap<>();
    private final Deque<LocalDateTime> cierres = new ArrayDeque<>();
    private final Map<String, Long> demandaPorPrestacion = new HashMap<>();
    private final Map<Long, EstadoBoxDTO> boxes = new TreeMap<>();
    private final Map<String, Long> fallidosPorTopico = new LinkedHashMap<>();

    private double minutosEsperaAcumulados;
    private long esperasMedidas;
    private String ultimoError = "-";

    public IndicadoresService() {
        this(Clock.systemDefaultZone());
    }

    IndicadoresService(Clock reloj) {
        this.reloj = reloj;
    }

    public synchronized boolean registrarEventoAtencion(AtencionEventoDTO evento) {
        if (PRESTACION_PRUEBA_REINTENTO.equals(evento.prestacion())) {
            throw new IllegalStateException("Falla temporal simulada para la atención " + evento.atencionId());
        }
        if (!eventosProcesados.add(evento.eventoId())) {
            return false;
        }

        Long id = evento.atencionId();
        String estado = evento.estado();
        estadoActual.put(id, estado);

        switch (estado) {
            case "SOLICITADA" -> demandaPorPrestacion.merge(evento.prestacion(), 1L, Long::sum);
            case "EN_ESPERA" -> inicioEspera.put(id, evento.ocurridoEn());
            case "EN_ATENCION" -> {
                LocalDateTime inicio = inicioEspera.remove(id);
                if (inicio != null) {
                    minutosEsperaAcumulados += Duration.between(inicio, evento.ocurridoEn()).toSeconds() / 60.0;
                    esperasMedidas++;
                }
            }
            case "CERRADA" -> cierres.addLast(evento.ocurridoEn());
            case "CANCELADA" -> inicioEspera.remove(id);
            default -> { }
        }
        return true;
    }

    public synchronized void actualizarBox(EstadoBoxDTO estado) {
        EstadoBoxDTO anterior = boxes.get(estado.boxId());
        if (anterior == null || !estado.actualizadoEn().isBefore(anterior.actualizadoEn())) {
            boxes.put(estado.boxId(), estado);
        }
    }

    public synchronized void eliminarBox(Long boxId) {
        boxes.remove(boxId);
    }

    public synchronized void registrarMensajeFallido(String topicoDlt, String error) {
        fallidosPorTopico.merge(topicoDlt, 1L, Long::sum);
        ultimoError = error;
    }

    public synchronized KpisResponse kpis(String range) {
        LocalDateTime haceUnaHora = LocalDateTime.now(reloj).minusHours(1);
        long cerradasUltimaHora = cierres.stream().filter(t -> t.isAfter(haceUnaHora)).count();

        double promedio = esperasMedidas == 0 ? 0.0
                : Math.round(minutosEsperaAcumulados / esperasMedidas * 10.0) / 10.0;

        long enEspera = contarEnEstado("EN_ESPERA");
        long enAtencion = contarEnEstado("EN_ATENCION");
        return new KpisResponse(range, cerradasUltimaHora, promedio, enEspera, enAtencion);
    }

    public synchronized List<PrestacionDemandaResponse> topPrestaciones(int limite) {
        return demandaPorPrestacion.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue(Comparator.reverseOrder())
                        .thenComparing(Map.Entry.<String, Long>comparingByKey()))
                .limit(limite)
                .map(e -> new PrestacionDemandaResponse(e.getKey(), e.getValue()))
                .toList();
    }

    public synchronized OcupacionBoxesResponse ocupacionBoxes() {
        List<BoxResponse> lista = new ArrayList<>();
        for (EstadoBoxDTO b : boxes.values()) {
            lista.add(new BoxResponse(b.boxId(), b.ocupado(), b.atencionId(), b.prestacion(), b.actualizadoEn()));
        }
        long ocupados = lista.stream().filter(BoxResponse::ocupado).count();
        return new OcupacionBoxesResponse(lista.size(), ocupados, lista.size() - ocupados, lista);
    }

    public synchronized DltResumenResponse resumenDlt() {
        long total = fallidosPorTopico.values().stream().mapToLong(Long::longValue).sum();
        return new DltResumenResponse(total, new LinkedHashMap<>(fallidosPorTopico), ultimoError);
    }

    private long contarEnEstado(String estado) {
        return estadoActual.values().stream().filter(estado::equals).count();
    }
}
