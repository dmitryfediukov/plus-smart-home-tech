package ru.yandex.practicum.collector;

import com.google.protobuf.Timestamp;
import org.apache.avro.specific.SpecificRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Service
public class EventPublisher {
    private static final long MIN_TIMESTAMP_SECONDS = -62_135_596_800L;
    private static final long MAX_TIMESTAMP_SECONDS = 253_402_300_799L;
    private static final int MAX_TIMESTAMP_NANOS = 999_999_999;

    private final KafkaTemplate<String, SpecificRecord> kafka;
    private final String sensorTopic;
    private final String hubTopic;

    public EventPublisher(KafkaTemplate<String, SpecificRecord> kafka,
                          @Value("${collector.kafka.sensor-topic}") String sensorTopic,
                          @Value("${collector.kafka.hub-topic}") String hubTopic) {
        this.kafka = kafka;
        this.sensorTopic = sensorTopic;
        this.hubTopic = hubTopic;
    }

    public CompletableFuture<Void> publish(SensorEventProto event) {
        String id = requireText(event.getId(), "id");
        String hubId = requireText(event.getHubId(), "hubId");
        Instant timestamp = event.hasTimestamp() ? toInstant(event.getTimestamp()) : Instant.now();

        SpecificRecord payload = switch (event.getPayloadCase()) {
            case CLIMATE_SENSOR -> {
                var climate = event.getClimateSensor();
                yield new ClimateSensorAvro(climate.getTemperatureC(), climate.getHumidity(), climate.getCo2Level());
            }
            case LIGHT_SENSOR -> {
                var light = event.getLightSensor();
                yield new LightSensorAvro(light.getLinkQuality(), light.getLuminosity());
            }
            case MOTION_SENSOR -> {
                var motion = event.getMotionSensor();
                yield new MotionSensorAvro(motion.getLinkQuality(), motion.getMotion(), motion.getVoltage());
            }
            case SWITCH_SENSOR -> new SwitchSensorAvro(event.getSwitchSensor().getState());
            case TEMPERATURE_SENSOR -> {
                var temperature = event.getTemperatureSensor();
                yield new TemperatureSensorAvro(id, hubId, timestamp,
                        temperature.getTemperatureC(), temperature.getTemperatureF());
            }
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Sensor payload is required");
        };
        return send(sensorTopic, hubId, new SensorEventAvro(id, hubId, timestamp, payload));
    }

    public CompletableFuture<Void> publish(HubEventProto event) {
        String hubId = requireText(event.getHubId(), "hubId");
        Instant timestamp = event.hasTimestamp() ? toInstant(event.getTimestamp()) : Instant.now();

        SpecificRecord payload = switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> {
                var added = event.getDeviceAdded();
                yield new DeviceAddedEventAvro(requireText(added.getId(), "device id"),
                        DeviceTypeAvro.valueOf(added.getType().name()));
            }
            case DEVICE_REMOVED -> new DeviceRemovedEventAvro(requireText(event.getDeviceRemoved().getId(), "device id"));
            case SCENARIO_ADDED -> {
                var added = event.getScenarioAdded();
                yield new ScenarioAddedEventAvro(requireText(added.getName(), "scenario name"),
                        added.getConditionList().stream().map(this::toAvro).toList(),
                        added.getActionList().stream().map(this::toAvro).toList());
            }
            case SCENARIO_REMOVED -> new ScenarioRemovedEventAvro(
                    requireText(event.getScenarioRemoved().getName(), "scenario name"));
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Hub payload is required");
        };
        return send(hubTopic, hubId, new HubEventAvro(hubId, timestamp, payload));
    }

    private ScenarioConditionAvro toAvro(ScenarioConditionProto condition) {
        Object value = switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        };
        return new ScenarioConditionAvro(requireText(condition.getSensorId(), "condition sensor id"),
                ConditionTypeAvro.valueOf(condition.getType().name()),
                ConditionOperationAvro.valueOf(condition.getOperation().name()), value);
    }

    private DeviceActionAvro toAvro(DeviceActionProto action) {
        return new DeviceActionAvro(requireText(action.getSensorId(), "action sensor id"),
                ActionTypeAvro.valueOf(action.getType().name()), action.hasValue() ? action.getValue() : null);
    }

    private CompletableFuture<Void> send(String topic, String hubId, SpecificRecord event) {
        try {
            return kafka.send(topic, hubId, event).thenApply(result -> null);
        } catch (KafkaException | org.apache.kafka.common.KafkaException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static String requireText(String value, String field) {
        if (value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
        return value;
    }

    private static Instant toInstant(Timestamp timestamp) {
        long seconds = timestamp.getSeconds();
        int nanos = timestamp.getNanos();
        if (seconds < MIN_TIMESTAMP_SECONDS || seconds > MAX_TIMESTAMP_SECONDS
                || nanos < 0 || nanos > MAX_TIMESTAMP_NANOS) {
            throw new IllegalArgumentException("Timestamp is outside the Protobuf range");
        }
        return Instant.ofEpochSecond(seconds, nanos);
    }
}
