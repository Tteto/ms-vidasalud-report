package cl.duoc.vidasalud.report.kafka;

import cl.duoc.vidasalud.report.kafka.dto.EstadoBoxDTO;
import cl.duoc.vidasalud.report.service.IndicadoresService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BoxesListener extends ReconstruccionDesdeInicio {

    private static final Logger log = LoggerFactory.getLogger(BoxesListener.class);

    private final ValidadorEventos validador;
    private final IndicadoresService indicadores;

    public BoxesListener(ValidadorEventos validador, IndicadoresService indicadores,
                         @Value("${app.kafka.reconstruir-al-iniciar:true}") boolean reconstruir) {
        super(reconstruir);
        this.validador = validador;
        this.indicadores = indicadores;
    }

    @KafkaListener(
            id = "report-ocupacion-listener",
            topics = "${app.kafka.topico-boxes}",
            groupId = "${app.kafka.grupo-ocupacion}",
            concurrency = "${app.kafka.concurrencia}",
            properties = "spring.json.value.default.type=cl.duoc.vidasalud.report.kafka.dto.EstadoBoxDTO")
    public void onEstadoBox(ConsumerRecord<String, EstadoBoxDTO> registro) {
        log.info("Kafka [report-ocupacion] recibido {} partición {} offset {} clave {}",
                registro.topic(), registro.partition(), registro.offset(), registro.key());

        if (registro.value() == null && registro.key() != null) {
            indicadores.eliminarBox(Long.valueOf(registro.key()));
            return;
        }

        EstadoBoxDTO estado = validador.validar(registro.value());
        indicadores.actualizarBox(estado);
        log.info("Kafka [report-ocupacion] box {} {}", estado.boxId(), estado.ocupado() ? "OCUPADO" : "LIBRE");
    }
}
