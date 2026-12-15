package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Service
@RequiredArgsConstructor
public class SnapshotAnalyzer {

    private final ScenarioRepository scenarioRepository;
    private final Map<String, SensorsSnapshotAvro> lastSnapshots = new ConcurrentHashMap<>();

    @Transactional(readOnly = true)
    public List<Scenario> findTriggeredScenarios(SensorsSnapshotAvro snapshot) {
        lastSnapshots.put(snapshot.getHubId(), snapshot);
        Map<String, SensorStateAvro> sensorStates = snapshot.getSensorsState();
        return scenarioRepository.findByHubId(snapshot.getHubId()).stream()
                .filter(scenario -> isTriggered(scenario, sensorStates))
                .toList();
    }

    @Transactional(readOnly = true)
    public Optional<Scenario> findTriggeredByLastSnapshot(String hubId, String scenarioName) {
        SensorsSnapshotAvro lastSnapshot = lastSnapshots.get(hubId);
        if (lastSnapshot == null) {
            return Optional.empty();
        }
        return scenarioRepository.findByHubIdAndName(hubId, scenarioName)
                .filter(scenario -> isTriggered(scenario, lastSnapshot.getSensorsState()));
    }

    private boolean isTriggered(Scenario scenario, Map<String, SensorStateAvro> sensorStates) {
        return scenario.getConditions().entrySet().stream()
                .allMatch(entry -> isSatisfied(entry.getValue(), sensorStates.get(entry.getKey())));
    }

    private boolean isSatisfied(Condition condition, SensorStateAvro sensorState) {
        if (sensorState == null || condition.getValue() == null) {
            return false;
        }
        Integer actualValue = condition.getType().extractValue(sensorState.getData());
        return actualValue != null && condition.getOperation().test(actualValue, condition.getValue());
    }
}