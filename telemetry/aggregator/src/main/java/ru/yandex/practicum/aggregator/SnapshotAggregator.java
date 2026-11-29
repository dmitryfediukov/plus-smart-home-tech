package ru.yandex.practicum.aggregator;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

@Component
public class SnapshotAggregator {
    private final Map<String, Map<String, SensorStateAvro>> statesByHub = new HashMap<>();
    private final KafkaTemplate<String, SensorsSnapshotAvro> producer;
    private final String snapshotsTopic;

    public SnapshotAggregator(KafkaTemplate<String, SensorsSnapshotAvro> producer,
                              @Value("${aggregator.kafka.snapshots-topic}") String snapshotsTopic) {
        this.producer = producer;
        this.snapshotsTopic = snapshotsTopic;
    }

    @KafkaListener(topics = "${aggregator.kafka.sensors-topic}", concurrency = "1")
    public void aggregate(SensorEventAvro event) {
        String hubId = event.getHubId();
        String sensorId = event.getId();
        Map<String, SensorStateAvro> states = statesByHub.computeIfAbsent(hubId, ignored -> new HashMap<>());
        SensorStateAvro previous = states.get(sensorId);
        if (previous != null && event.getTimestamp().isBefore(previous.getTimestamp())) {
            return;
        }

        var incoming = new SensorStateAvro(event.getTimestamp(), event.getPayload());
        if (previous != null && Objects.equals(incoming.getData(), previous.getData())) {
            states.put(sensorId, incoming);
            return;
        }

        Map<String, SensorStateAvro> updatedStates = new HashMap<>(states);
        updatedStates.put(sensorId, incoming);
        var updatedSnapshot = new SensorsSnapshotAvro(hubId, event.getTimestamp(), updatedStates);

        // The listener can commit the input offset only after Kafka acknowledges the snapshot.
        producer.send(snapshotsTopic, hubId, updatedSnapshot).join();
        states.put(sensorId, incoming);
    }
}
