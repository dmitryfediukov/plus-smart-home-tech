package ru.yandex.practicum.analyzer;

import java.util.HashSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;

@Component
public class HubEventProcessor {
    private static final Logger log = LoggerFactory.getLogger(HubEventProcessor.class);
    private final HubRepository hubs;
    private final SensorRepository sensors;
    private final ScenarioRepository scenarios;
    private final ConditionRepository conditions;
    private final ActionRepository actions;

    public HubEventProcessor(HubRepository hubs, SensorRepository sensors, ScenarioRepository scenarios,
                      ConditionRepository conditions, ActionRepository actions) {
        this.hubs = hubs;
        this.sensors = sensors;
        this.scenarios = scenarios;
        this.conditions = conditions;
        this.actions = actions;
    }

    @Transactional
    @KafkaListener(topics = "${analyzer.kafka.hubs-topic}", groupId = "${analyzer.kafka.hubs-group}",
            properties = "spring.deserializer.value.delegate.class=ru.yandex.practicum.analyzer.HubEventDeserializer")
    public void process(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro added -> addSensor(hubId, added);
            case DeviceRemovedEventAvro removed -> removeSensor(hubId, removed.getId());
            case ScenarioAddedEventAvro added -> saveScenario(hubId, added);
            case ScenarioRemovedEventAvro removed ->
                    scenarios.findByHubIdAndName(hubId, removed.getName()).ifPresent(scenario -> deleteScenario(scenario.getId()));
            default -> throw new IllegalArgumentException("Unsupported hub event payload");
        }
    }

    private void addSensor(String hubId, DeviceAddedEventAvro event) {
        sensors.findById(event.getId()).ifPresentOrElse(sensor -> {
            if (!sensor.getHubId().equals(hubId)) {
                log.warn("Sensor {} already belongs to another hub", event.getId());
            }
        }, () -> {
            hubs.ensureExists(hubId);
            sensors.save(new Sensor(event.getId(), hubId, event.getType()));
        });
    }

    private void removeSensor(String hubId, String sensorId) {
        sensors.findByIdAndHubId(sensorId, hubId).ifPresent(sensor -> {
            scenarios.findIdsUsingSensor(sensorId).forEach(this::deleteScenario);
            sensors.delete(sensor);
        });
    }

    private void saveScenario(String hubId, ScenarioAddedEventAvro event) {
        var sensorIds = new HashSet<String>();
        event.getConditions().forEach(condition -> sensorIds.add(condition.getSensorId()));
        event.getActions().forEach(action -> sensorIds.add(action.getSensorId()));
        if (event.getConditions().isEmpty() || event.getActions().isEmpty()
                || sensors.countByHubIdAndIdIn(hubId, sensorIds) != sensorIds.size()) {
            log.warn("Skipping scenario {} for hub {} with missing conditions, actions or devices", event.getName(), hubId);
            return;
        }

        var scenario = scenarios.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> scenarios.saveAndFlush(new Scenario(hubId, event.getName())));
        conditions.deleteForScenario(scenario.getId());
        actions.deleteForScenario(scenario.getId());
        for (var condition : event.getConditions()) {
            Integer value = switch (condition.getValue()) {
                case Boolean flag -> flag ? 1 : 0;
                case Integer number -> number;
                case null -> null;
                default -> throw new IllegalArgumentException("Unsupported scenario condition value");
            };
            var stored = conditions.save(new Condition(condition.getType(), condition.getOperation(), value));
            conditions.link(scenario.getId(), condition.getSensorId(), stored.getId());
        }
        for (var action : event.getActions()) {
            var stored = actions.save(new Action(action.getType(), action.getValue()));
            actions.link(scenario.getId(), action.getSensorId(), stored.getId());
        }
    }

    private void deleteScenario(long id) {
        conditions.deleteForScenario(id);
        actions.deleteForScenario(id);
        scenarios.deleteById(id);
    }
}
