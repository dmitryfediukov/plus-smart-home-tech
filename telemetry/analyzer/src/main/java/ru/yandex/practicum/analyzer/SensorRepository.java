package ru.yandex.practicum.analyzer;

import java.util.Collection;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

public interface SensorRepository extends JpaRepository<Sensor, String> {
    Optional<Sensor> findByIdAndHubId(String id, String hubId);
    long countByHubIdAndIdIn(String hubId, Collection<String> ids);
}
