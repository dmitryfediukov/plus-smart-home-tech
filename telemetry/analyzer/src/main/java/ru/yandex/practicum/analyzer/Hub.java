package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "hubs")
public class Hub {
    @Id
    private String id;
    private byte[] snapshot;

    protected Hub() {
    }

    public Hub(String id, byte[] snapshot) {
        this.id = id;
        this.snapshot = snapshot;
    }

    public String getId() {
        return id;
    }

    public byte[] getSnapshot() {
        return snapshot;
    }

    public void setSnapshot(byte[] snapshot) {
        this.snapshot = snapshot;
    }
}
