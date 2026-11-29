package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Column;

@Entity
@Table(name = "snapshot_offsets")
class SnapshotOffset {
    @Id
    @Column(name = "stream_key")
    String id;
    long processedOffset;

    protected SnapshotOffset() {
    }

    SnapshotOffset(String id, long processedOffset) {
        this.id = id;
        this.processedOffset = processedOffset;
    }
}
