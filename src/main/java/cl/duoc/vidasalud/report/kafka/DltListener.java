package cl.duoc.vidasalud.report.kafka;

import cl.duoc.vidasalud.report.service.IndicadoresService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
public class DltListener {

    private static final Logger log = LoggerFactory.getLogger(DltListener.class);

    private final IndicadoresService indicadores;

    public DltListener(IndicadoresService indicadores) {
        this.indicadores = indicadores;
    }

    @KafkaListener(
            id = "report-dlt-listener",
            topics = {"${app.kafka.topico-atenciones}${app.kafka.sufijo-dlt}",
                      "${app.kafka.topico-boxes}${app.kafka.sufijo-dlt}"},
            groupId = "${app.kafka.grupo-dlt}",
            concurrency = "1",
            properties = "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer")
    public void onMensajeFallido(ConsumerRecord<String, String> registro) {
        String topicoOriginal = header(registro, KafkaHeaders.DLT_ORIGINAL_TOPIC);
        String offsetOriginal = header(registro, KafkaHeaders.DLT_ORIGINAL_OFFSET);
        String error = header(registro, KafkaHeaders.DLT_EXCEPTION_MESSAGE);

        log.error("Kafka [DLT] {} partición {} offset {} | original: {} offset {} | error: {} | valor: {}",
                registro.topic(), registro.partition(), registro.offset(),
                topicoOriginal, offsetOriginal, error, registro.value());

        indicadores.registrarMensajeFallido(registro.topic(), error);
    }

    private static String header(ConsumerRecord<?, ?> registro, String nombre) {
        Header h = registro.headers().lastHeader(nombre);
        if (h == null || h.value() == null) {
            return "-";
        }
        if (KafkaHeaders.DLT_ORIGINAL_OFFSET.equals(nombre) && h.value().length == Long.BYTES) {
            return String.valueOf(java.nio.ByteBuffer.wrap(h.value()).getLong());
        }
        return new String(h.value(), StandardCharsets.UTF_8);
    }
}
