package ru.yandex.practicum.analyzer;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import com.google.protobuf.Timestamp;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;

@Component
public class HubRouterClient {
    @GrpcClient("hub-router")
    private HubRouterControllerBlockingStub stub;

    void send(String hubId, String scenario, Instant timestamp, ActionRepository.Entry action) {
        var deviceAction = DeviceActionProto.newBuilder()
                .setSensorId(action.getSensorId())
                .setType(ActionTypeProto.valueOf(action.getType()));
        if (action.getValue() != null) {
            deviceAction.setValue(action.getValue());
        }
        var request = DeviceActionRequest.newBuilder()
                .setHubId(hubId)
                .setScenarioName(scenario)
                .setTimestamp(Timestamp.newBuilder().setSeconds(timestamp.getEpochSecond()).setNanos(timestamp.getNano()))
                .setAction(deviceAction)
                .build();
        stub.withDeadlineAfter(3, TimeUnit.SECONDS).handleDeviceAction(request);
    }
}
