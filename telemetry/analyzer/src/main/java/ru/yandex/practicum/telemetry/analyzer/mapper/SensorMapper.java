package ru.yandex.practicum.telemetry.analyzer.mapper;

import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;

public final class SensorMapper {

    private SensorMapper() {
    }

    public static Sensor toSensor(String hubId, DeviceAddedEventAvro event) {
        return new Sensor(event.getId(), hubId);
    }
}