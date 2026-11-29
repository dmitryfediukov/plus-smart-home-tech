package ru.yandex.practicum.analyzer;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

public interface ScenarioRepository extends JpaRepository<Scenario, Long> {
    List<Scenario> findByHubIdOrderById(String hubId);
    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    @Query(value = """
            SELECT scenario_id FROM scenario_conditions WHERE sensor_id = :sensorId
            UNION
            SELECT scenario_id FROM scenario_actions WHERE sensor_id = :sensorId
            """, nativeQuery = true)
    List<Long> findIdsUsingSensor(String sensorId);
}
