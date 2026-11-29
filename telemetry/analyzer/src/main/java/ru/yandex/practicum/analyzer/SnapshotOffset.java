package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Column;

@Entity
@Table(name = "snapshot_offsets")
public class SnapshotOffset {
    @Id
    @Column(name = "stream_key")
    private String id;
    private long processedOffset;

    protected SnapshotOffset() {
    }

    public SnapshotOffset(String id, long processedOffset) {
        this.id = id;
        this.processedOffset = processedOffset;
    }

    public String getId() {
        return id;
    }

    public long getProcessedOffset() {
        return processedOffset;
    }
}
