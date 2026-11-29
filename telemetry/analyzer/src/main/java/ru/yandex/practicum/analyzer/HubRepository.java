package ru.yandex.practicum.analyzer;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;

public interface HubRepository extends JpaRepository<Hub, String> {
    @Modifying
    @Query(value = "INSERT INTO hubs(id) VALUES (:id) ON CONFLICT (id) DO NOTHING", nativeQuery = true)
    void ensureExists(String id);
}
