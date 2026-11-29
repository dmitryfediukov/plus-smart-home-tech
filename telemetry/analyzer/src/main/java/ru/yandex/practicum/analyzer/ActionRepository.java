package ru.yandex.practicum.analyzer;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface ActionRepository extends JpaRepository<Action, Long> {
    interface Entry {
        String getSensorId();
        String getType();
        Integer getValue();
    }

    @Modifying
    @Query(value = """
            INSERT INTO scenario_actions(scenario_id, sensor_id, action_id)
            VALUES (:scenarioId, :sensorId, :entryId)
            """, nativeQuery = true)
    void link(long scenarioId, String sensorId, long entryId);

    @Query(value = """
            SELECT link.sensor_id AS "sensorId", entry.type, entry.value
            FROM scenario_actions link
            JOIN actions entry ON entry.id = link.action_id
            WHERE link.scenario_id = :scenarioId
            ORDER BY entry.id
            """, nativeQuery = true)
    List<Entry> findEntries(long scenarioId);

    @Modifying
    @Query(value = """
            DELETE FROM actions WHERE id IN (
                SELECT action_id FROM scenario_actions WHERE scenario_id = :scenarioId
            )
            """, nativeQuery = true)
    void deleteForScenario(long scenarioId);
}
