package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Enumerated;
import jakarta.persistence.EnumType;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;

@Entity
@Table(name = "sensors")
class Sensor {
    @Id
    String id;
    String hubId;
    @Enumerated(EnumType.STRING)
    DeviceTypeAvro type;

    protected Sensor() {
    }

    Sensor(String id, String hubId, DeviceTypeAvro type) {
        this.id = id;
        this.hubId = hubId;
        this.type = type;
    }
}
