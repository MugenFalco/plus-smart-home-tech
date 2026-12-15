package ru.yandex.practicum.telemetry.analyzer.client;

import com.google.protobuf.Timestamp;
import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;

import java.time.Instant;

@Slf4j
@Component
public class HubRouterClient {

    private final HubRouterControllerGrpc.HubRouterControllerBlockingStub hubRouterClient;

    public HubRouterClient(@GrpcClient("hub-router")
                           HubRouterControllerGrpc.HubRouterControllerBlockingStub hubRouterClient) {
        this.hubRouterClient = hubRouterClient;
    }

    public void executeActions(Scenario scenario) {
        scenario.getActions().forEach((sensorId, action) -> send(toRequest(scenario, sensorId, action)));
    }

    private DeviceActionRequest toRequest(Scenario scenario, String sensorId, Action action) {
        DeviceActionProto.Builder actionProto = DeviceActionProto.newBuilder()
                .setSensorId(sensorId)
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            actionProto.setValue(action.getValue());
        }

        Instant now = Instant.now();
        return DeviceActionRequest.newBuilder()
                .setHubId(scenario.getHubId())
                .setScenarioName(scenario.getName())
                .setAction(actionProto)
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(now.getEpochSecond())
                        .setNanos(now.getNano()))
                .build();
    }

    private void send(DeviceActionRequest request) {
        try {
            hubRouterClient.handleDeviceAction(request);
            log.info("Сценарий {} хаба {}: отправлено действие {} для устройства {}",
                    request.getScenarioName(), request.getHubId(),
                    request.getAction().getType(), request.getAction().getSensorId());
        } catch (StatusRuntimeException e) {
            log.error("Не удалось отправить действие сценария {} хаба {} в Hub Router",
                    request.getScenarioName(), request.getHubId(), e);
        }
    }
}