package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "hubs")
class Hub {
    @Id
    String id;
    byte[] snapshot;

    protected Hub() {
    }

    Hub(String id, byte[] snapshot) {
        this.id = id;
        this.snapshot = snapshot;
    }
}
