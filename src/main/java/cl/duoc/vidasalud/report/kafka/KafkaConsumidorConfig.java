package cl.duoc.vidasalud.report.kafka;

import cl.duoc.vidasalud.report.exception.EventoInvalidoException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.support.converter.ConversionException;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaConsumidorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumidorConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.sufijo-dlt}")
    private String sufijoDlt;

    private Map<String, Object> configProductorDlt() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "ms-vidasalud-report-dlt");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return props;
    }

    @Bean
    public KafkaTemplate<String, Object> plantillaDltJson() {
        Map<String, Object> props = configProductorDlt();
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    @Bean
    public KafkaTemplate<String, byte[]> plantillaDltBytes() {
        Map<String, Object> props = configProductorDlt();
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    @Bean
    public DeadLetterPublishingRecoverer recuperadorDlt(KafkaTemplate<String, Object> plantillaDltJson,
                                                      KafkaTemplate<String, byte[]> plantillaDltBytes) {
        Map<Class<?>, KafkaOperations<?, ?>> plantillas = new LinkedHashMap<>();
        plantillas.put(byte[].class, plantillaDltBytes);
        plantillas.put(Object.class, plantillaDltJson);

        DeadLetterPublishingRecoverer recuperador = new DeadLetterPublishingRecoverer(plantillas,
                (registro, excepcion) -> {
                    log.error("Kafka -> DLT: {} partición {} offset {} (clave {}) enviado a {}{}. Causa: {}",
                            registro.topic(), registro.partition(), registro.offset(), registro.key(),
                            registro.topic(), sufijoDlt, causaRaiz(excepcion));
                    return new org.apache.kafka.common.TopicPartition(registro.topic() + sufijoDlt, registro.partition());
                });
        return recuperador;
    }

    @Bean
    public CommonErrorHandler manejadorErroresKafka(
            DeadLetterPublishingRecoverer recuperadorDlt,
            @Value("${app.kafka.reintentos.maximo}") int maxReintentos,
            @Value("${app.kafka.reintentos.intervalo-inicial-ms}") long intervaloInicial,
            @Value("${app.kafka.reintentos.multiplicador}") double multiplicador,
            @Value("${app.kafka.reintentos.intervalo-maximo-ms}") long intervaloMaximo) {

        ExponentialBackOff backOff = new ExponentialBackOffWithMaxRetries(maxReintentos);
        backOff.setInitialInterval(intervaloInicial);
        backOff.setMultiplier(multiplicador);
        backOff.setMaxInterval(intervaloMaximo);

        DefaultErrorHandler manejador = new DefaultErrorHandler(recuperadorDlt, backOff);

        manejador.addNotRetryableExceptions(
                EventoInvalidoException.class,
                ConversionException.class,
                IllegalArgumentException.class);

        manejador.setRetryListeners((registro, excepcion, intento) ->
                log.warn("Kafka: intento {} fallido en {} partición {} offset {} (clave {}): {}",
                        intento, registro.topic(), registro.partition(), registro.offset(),
                        registro.key(), causaRaiz(excepcion)));
        return manejador;
    }

    private NewTopic topicoDlt(String nombre, int particiones, int replicas, String retencionMs) {
        return TopicBuilder.name(nombre)
                .partitions(particiones)
                .replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, retencionMs)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .build();
    }

    @Bean
    public NewTopic topicoAtencionesDlt(@Value("${app.kafka.topico-atenciones}") String topico,
                                        @Value("${app.kafka.particiones-dlt}") int particiones,
                                        @Value("${app.kafka.replicas-dlt}") int replicas,
                                        @Value("${app.kafka.retencion-dlt-ms}") String retencion) {
        return topicoDlt(topico + sufijoDlt, particiones, replicas, retencion);
    }

    @Bean
    public NewTopic topicoBoxesDlt(@Value("${app.kafka.topico-boxes}") String topico,
                                   @Value("${app.kafka.particiones-dlt}") int particiones,
                                   @Value("${app.kafka.replicas-dlt}") int replicas,
                                   @Value("${app.kafka.retencion-dlt-ms}") String retencion) {
        return topicoDlt(topico + sufijoDlt, particiones, replicas, retencion);
    }

    static String causaRaiz(Throwable t) {
        Throwable actual = t;
        while (actual.getCause() != null && actual.getCause() != actual) {
            actual = actual.getCause();
        }
        return actual.getClass().getSimpleName() + ": " + actual.getMessage();
    }
}
