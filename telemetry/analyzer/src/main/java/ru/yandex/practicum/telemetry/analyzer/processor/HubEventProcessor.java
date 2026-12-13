package ru.yandex.practicum.telemetry.analyzer.processor;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.config.KafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.service.HubEventService;
import ru.yandex.practicum.telemetry.analyzer.service.SnapshotAnalyzer;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {

    private final KafkaConsumer<String, HubEventAvro> consumer;
    private final HubEventService hubEventService;
    private final SnapshotAnalyzer snapshotAnalyzer;
    private final HubRouterClient hubRouterClient;
    private final KafkaProperties kafkaProperties;

    @Override
    public void run() {
        ConsumerShutdownHook.register(consumer);
        OffsetCommitter offsetCommitter = new OffsetCommitter(consumer, kafkaProperties.getCommitBatchSize());

        try {
            consumer.subscribe(List.of(kafkaProperties.getTopics().getHubs()));

            while (true) {
                ConsumerRecords<String, HubEventAvro> records = consumer.poll(kafkaProperties.getPollTimeout());

                for (ConsumerRecord<String, HubEventAvro> record : records) {
                    handleRecord(record);
                    offsetCommitter.markProcessed(record);
                }
            }
        } catch (WakeupException ignored) {
            // смещения фиксируются и консьюмер закрывается в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий хабов, обработка остановлена", e);
        } finally {
            try {
                offsetCommitter.commitProcessed();
            } finally {
                log.info("Закрываем консьюмер событий хабов");
                consumer.close();
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, HubEventAvro> record) {
        HubEventAvro event = record.value();
        hubEventService.handle(event);
        if (event.getPayload() instanceof ScenarioAddedEventAvro scenarioAdded) {
            snapshotAnalyzer.findTriggeredByLastSnapshot(event.getHubId(), scenarioAdded.getName())
                    .ifPresent(hubRouterClient::executeActions);
        }
    }
}