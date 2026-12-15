package ru.yandex.practicum.telemetry.analyzer.repository;

import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;

import java.util.List;
import java.util.Optional;

public interface ScenarioRepository extends JpaRepository<Scenario, Long> {

    @EntityGraph(attributePaths = {"conditions", "actions"})
    List<Scenario> findByHubId(String hubId);

    @EntityGraph(attributePaths = {"conditions", "actions"})
    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    @Query("""
            select distinct s from Scenario s
            left join s.conditions c
            left join s.actions a
            where s.hubId = :hubId and (key(c) = :sensorId or key(a) = :sensorId)
            """)
    List<Scenario> findAllByHubIdAndSensorId(@Param("hubId") String hubId, @Param("sensorId") String sensorId);
}