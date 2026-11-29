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
    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();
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
        SensorsSnapshotAvro snapshot = snapshots.get(hubId);
        Map<String, SensorStateAvro> states = snapshot == null ? Map.of() : snapshot.getSensorsState();
        SensorStateAvro previous = states.get(event.getId());
        if (previous != null && (event.getTimestamp().isBefore(previous.getTimestamp())
                || Objects.equals(event.getPayload(), previous.getData()))) {
            return;
        }

        Map<String, SensorStateAvro> updatedStates = new HashMap<>(states);
        updatedStates.put(event.getId(), new SensorStateAvro(event.getTimestamp(), event.getPayload()));
        var updatedSnapshot = new SensorsSnapshotAvro(hubId, event.getTimestamp(), updatedStates);

        // The listener can commit the input offset only after Kafka acknowledges the snapshot.
        producer.send(snapshotsTopic, hubId, updatedSnapshot).join();
        snapshots.put(hubId, updatedSnapshot);
    }
}
