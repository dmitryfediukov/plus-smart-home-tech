package ru.yandex.practicum.analyzer;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface ConditionRepository extends JpaRepository<Condition, Long> {
    interface Entry {
        String getSensorId();
        String getType();
        String getOperation();
        Integer getValue();
    }

    @Modifying
    @Query(value = """
            INSERT INTO scenario_conditions(scenario_id, sensor_id, condition_id)
            VALUES (:scenarioId, :sensorId, :entryId)
            """, nativeQuery = true)
    void link(long scenarioId, String sensorId, long entryId);

    @Query(value = """
            SELECT link.sensor_id AS "sensorId", entry.type, entry.operation, entry.value
            FROM scenario_conditions link
            JOIN conditions entry ON entry.id = link.condition_id
            WHERE link.scenario_id = :scenarioId
            ORDER BY entry.id
            """, nativeQuery = true)
    List<Entry> findEntries(long scenarioId);

    @Modifying
    @Query(value = """
            DELETE FROM conditions WHERE id IN (
                SELECT condition_id FROM scenario_conditions WHERE scenario_id = :scenarioId
            )
            """, nativeQuery = true)
    void deleteForScenario(long scenarioId);
}
