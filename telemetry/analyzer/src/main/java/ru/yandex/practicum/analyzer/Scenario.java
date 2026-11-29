package ru.yandex.practicum.analyzer;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;

@Entity
@Table(name = "scenarios")
class Scenario {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    Long id;
    String hubId;
    String name;

    protected Scenario() {
    }

    Scenario(String hubId, String name) {
        this.hubId = hubId;
        this.name = name;
    }
}
