package ru.yandex.practicum.analyzer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.serialization.AvroSerializer;

@Component
public class SnapshotProcessor {
    private final HubRepository hubs;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;
    private final SnapshotOffsetRepository offsets;
    private final HubRouterClient router;
    private final String groupId;
    private final AvroSerializer serializer = new AvroSerializer();

    public SnapshotProcessor(HubRepository hubs, ScenarioRepository scenarios, ConditionRepository conditions,
                      ActionRepository actions, SnapshotOffsetRepository offsets, HubRouterClient router,
                      @Value("${analyzer.kafka.snapshots-group}") String groupId) {
        this.hubs = hubs;
        this.scenarios = scenarios;
        this.conditions = conditions;
        this.actions = actions;
        this.offsets = offsets;
        this.router = router;
        this.groupId = groupId;
    }

    // Scenario metadata, conditions and actions are queried separately while hub events can update them.
    @Transactional(isolation = Isolation.REPEATABLE_READ)
    @KafkaListener(topics = "${analyzer.kafka.snapshots-topic}", groupId = "${analyzer.kafka.snapshots-group}",
            properties = "spring.deserializer.value.delegate.class=ru.yandex.practicum.analyzer.SensorsSnapshotDeserializer")
    public void process(ConsumerRecord<String, SensorsSnapshotAvro> record) {
        String streamKey = groupId + ":" + record.topic() + ":" + record.partition();
        if (offsets.findById(streamKey).filter(saved -> saved.getProcessedOffset() >= record.offset()).isPresent()) {
            return;
        }

        var snapshot = record.value();
        String hubId = snapshot.getHubId();
        hubs.ensureExists(hubId);
        for (var scenario : scenarios.findByHubIdOrderById(hubId)) {
            var predicates = conditions.findEntries(scenario.getId());
            if (!predicates.isEmpty() && predicates.stream().allMatch(condition -> ScenarioMatcher.matches(snapshot, condition))) {
                for (var action : actions.findEntries(scenario.getId())) {
                    router.send(hubId, scenario.getName(), snapshot.getTimestamp(), action);
                }
            }
        }

        var hub = hubs.findById(hubId).orElseThrow();
        hub.setSnapshot(serializer.serialize(record.topic(), snapshot));
        offsets.save(new SnapshotOffset(streamKey, record.offset()));
    }
}
