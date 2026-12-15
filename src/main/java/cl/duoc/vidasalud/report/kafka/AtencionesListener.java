package cl.duoc.vidasalud.report.kafka;

import cl.duoc.vidasalud.report.entity.ReporteEvento;
import cl.duoc.vidasalud.report.repository.ReporteEventoRepository;
import cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO;
import cl.duoc.vidasalud.report.service.IndicadoresService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AtencionesListener extends ReconstruccionDesdeInicio {

    private static final Logger log = LoggerFactory.getLogger(AtencionesListener.class);

    private final ValidadorEventos validador;
    private final IndicadoresService indicadores;
    private final ReporteEventoRepository repository;

    public AtencionesListener(ValidadorEventos validador, IndicadoresService indicadores,
                              ReporteEventoRepository repository,
                              @Value("${app.kafka.reconstruir-al-iniciar:true}") boolean reconstruir) {
        super(reconstruir);
        this.validador = validador;
        this.indicadores = indicadores;
        this.repository = repository;
    }

    @KafkaListener(
            id = "report-kpis-listener",
            topics = "${app.kafka.topico-atenciones}",
            groupId = "${app.kafka.grupo-kpis}",
            concurrency = "${app.kafka.concurrencia}",
            properties = "spring.json.value.default.type=cl.duoc.vidasalud.report.kafka.dto.AtencionEventoDTO")
    public void onEvento(ConsumerRecord<String, AtencionEventoDTO> registro) {
        log.info("Kafka [report-kpis] recibido {} partición {} offset {} clave {}",
                registro.topic(), registro.partition(), registro.offset(), registro.key());

        AtencionEventoDTO evento = validador.validar(registro.value());
        boolean aplicado = indicadores.registrarEventoAtencion(evento);
        repository.save(new ReporteEvento(evento));

        if (aplicado) {
            log.info("Kafka [report-kpis] atención {} -> {} aplicada a los KPIs", evento.atencionId(), evento.estado());
        } else {
            log.debug("Kafka [report-kpis] evento {} repetido, se ignora", evento.eventoId());
        }
    }
}
