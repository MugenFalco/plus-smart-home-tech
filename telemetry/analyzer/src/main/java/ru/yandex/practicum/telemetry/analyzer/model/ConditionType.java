package ru.yandex.practicum.telemetry.analyzer.model;

import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

public enum ConditionType {
    MOTION {
        @Override
        public Integer extractValue(Object sensorData) {
            return sensorData instanceof MotionSensorAvro sensor ? toInt(sensor.getMotion()) : null;
        }
    },
    LUMINOSITY {
        @Override
        public Integer extractValue(Object sensorData) {
            return sensorData instanceof LightSensorAvro sensor ? sensor.getLuminosity() : null;
        }
    },
    SWITCH {
        @Override
        public Integer extractValue(Object sensorData) {
            return sensorData instanceof SwitchSensorAvro sensor ? toInt(sensor.getState()) : null;
        }
    },
    TEMPERATURE {
        @Override
        public Integer extractValue(Object sensorData) {
            return switch (sensorData) {
                case ClimateSensorAvro sensor -> sensor.getTemperatureC();
                case TemperatureSensorAvro sensor -> sensor.getTemperatureC();
                default -> null;
            };
        }
    },
    CO2LEVEL {
        @Override
        public Integer extractValue(Object sensorData) {
            return sensorData instanceof ClimateSensorAvro sensor ? sensor.getCo2Level() : null;
        }
    },
    HUMIDITY {
        @Override
        public Integer extractValue(Object sensorData) {
            return sensorData instanceof ClimateSensorAvro sensor ? sensor.getHumidity() : null;
        }
    };

    public abstract Integer extractValue(Object sensorData);

    private static int toInt(boolean value) {
        return value ? 1 : 0;
    }
}