package cl.duoc.vidasalud.report.kafka;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerSeekAware;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public abstract class ReconstruccionDesdeInicio implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(ReconstruccionDesdeInicio.class);

    private final boolean reconstruir;
    private final Set<TopicPartition> yaReconstruidas = ConcurrentHashMap.newKeySet();

    protected ReconstruccionDesdeInicio(boolean reconstruir) {
        this.reconstruir = reconstruir;
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> asignadas, ConsumerSeekCallback callback) {
        if (!reconstruir) {
            return;
        }
        List<TopicPartition> nuevas = new ArrayList<>();
        for (TopicPartition tp : asignadas.keySet()) {
            if (yaReconstruidas.add(tp)) {
                nuevas.add(tp);
            }
        }
        if (!nuevas.isEmpty()) {
            log.info("Kafka: reconstruyendo estado desde el inicio de {}", nuevas);
            callback.seekToBeginning(nuevas);
        }
    }
}
