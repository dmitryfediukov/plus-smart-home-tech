package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.JpaRepository;

interface SnapshotOffsetRepository extends JpaRepository<SnapshotOffset, String> {
}
