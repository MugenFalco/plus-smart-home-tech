package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.mapper.ScenarioMapper;
import ru.yandex.practicum.telemetry.analyzer.mapper.SensorMapper;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {

    private final SensorRepository sensorRepository;
    private final ScenarioRepository scenarioRepository;

    @Transactional
    public void handle(HubEventAvro event) {
        String hubId = event.getHubId();
        switch (event.getPayload()) {
            case DeviceAddedEventAvro deviceAdded -> addSensor(hubId, deviceAdded);
            case DeviceRemovedEventAvro deviceRemoved -> removeSensor(hubId, deviceRemoved);
            case ScenarioAddedEventAvro scenarioAdded -> addScenario(hubId, scenarioAdded);
            case ScenarioRemovedEventAvro scenarioRemoved -> removeScenario(hubId, scenarioRemoved);
            default -> log.warn("Неизвестный тип события хаба: {}", event.getPayload().getClass().getSimpleName());
        }
    }

    private void addSensor(String hubId, DeviceAddedEventAvro event) {
        if (sensorRepository.existsById(event.getId())) {
            log.debug("Датчик {} уже зарегистрирован, событие пропущено", event.getId());
            return;
        }
        sensorRepository.save(SensorMapper.toSensor(hubId, event));
        log.info("Датчик {} зарегистрирован в хабе {}", event.getId(), hubId);
    }

    private void removeSensor(String hubId, DeviceRemovedEventAvro event) {
        sensorRepository.findByIdAndHubId(event.getId(), hubId).ifPresent(sensor -> {
            scenarioRepository.deleteAll(scenarioRepository.findAllByHubIdAndSensorId(hubId, sensor.getId()));
            sensorRepository.delete(sensor);
            log.info("Датчик {} удалён из хаба {} вместе со сценариями, которые его использовали",
                    sensor.getId(), hubId);
        });
    }

    private void addScenario(String hubId, ScenarioAddedEventAvro event) {
        Set<String> sensorIds = Stream.concat(
                        event.getConditions().stream().map(ScenarioConditionAvro::getSensorId),
                        event.getActions().stream().map(DeviceActionAvro::getSensorId))
                .collect(Collectors.toSet());

        if (sensorRepository.countByIdInAndHubId(sensorIds, hubId) != sensorIds.size()) {
            log.warn("Сценарий {} хаба {} пропущен: не все его датчики зарегистрированы в хабе",
                    event.getName(), hubId);
            return;
        }

        scenarioRepository.findByHubIdAndName(hubId, event.getName()).ifPresent(existing -> {
            scenarioRepository.delete(existing);
            scenarioRepository.flush();
        });
        scenarioRepository.save(ScenarioMapper.toScenario(hubId, event));
        log.info("Сценарий {} сохранён для хаба {}", event.getName(), hubId);
    }

    private void removeScenario(String hubId, ScenarioRemovedEventAvro event) {
        scenarioRepository.findByHubIdAndName(hubId, event.getName()).ifPresent(scenario -> {
            scenarioRepository.delete(scenario);
            log.info("Сценарий {} удалён из хаба {}", event.getName(), hubId);
        });
    }
}