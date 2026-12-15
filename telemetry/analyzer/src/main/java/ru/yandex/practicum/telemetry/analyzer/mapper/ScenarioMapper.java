package ru.yandex.practicum.telemetry.analyzer.mapper;

import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.ActionType;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;

public final class ScenarioMapper {

    private ScenarioMapper() {
    }

    public static Scenario toScenario(String hubId, ScenarioAddedEventAvro event) {
        Scenario scenario = new Scenario();
        scenario.setHubId(hubId);
        scenario.setName(event.getName());

        for (ScenarioConditionAvro condition : event.getConditions()) {
            scenario.getConditions().put(condition.getSensorId(), toCondition(condition));
        }
        for (DeviceActionAvro action : event.getActions()) {
            scenario.getActions().put(action.getSensorId(), toAction(action));
        }
        return scenario;
    }

    private static Condition toCondition(ScenarioConditionAvro conditionAvro) {
        Condition condition = new Condition();
        condition.setType(ConditionType.valueOf(conditionAvro.getType().name()));
        condition.setOperation(ConditionOperation.valueOf(conditionAvro.getOperation().name()));
        condition.setValue(toInteger(conditionAvro.getValue()));
        return condition;
    }

    private static Action toAction(DeviceActionAvro actionAvro) {
        Action action = new Action();
        action.setType(ActionType.valueOf(actionAvro.getType().name()));
        action.setValue(actionAvro.getValue());
        return action;
    }

    private static Integer toInteger(Object value) {
        return switch (value) {
            case null -> null;
            case Integer intValue -> intValue;
            case Boolean boolValue -> boolValue ? 1 : 0;
            default -> throw new IllegalArgumentException("Неподдерживаемый тип значения условия: " + value.getClass());
        };
    }
}