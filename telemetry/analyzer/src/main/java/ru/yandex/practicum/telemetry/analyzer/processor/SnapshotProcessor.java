package ru.yandex.practicum.telemetry.analyzer.processor;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.config.KafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.service.SnapshotAnalyzer;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotProcessor {

    private final KafkaConsumer<String, SensorsSnapshotAvro> consumer;
    private final SnapshotAnalyzer snapshotAnalyzer;
    private final HubRouterClient hubRouterClient;
    private final KafkaProperties kafkaProperties;

    public void start() {
        ConsumerShutdownHook.register(consumer);
        OffsetCommitter offsetCommitter = new OffsetCommitter(consumer, kafkaProperties.getCommitBatchSize());

        try {
            consumer.subscribe(List.of(kafkaProperties.getTopics().getSnapshots()));

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records =
                        consumer.poll(kafkaProperties.getPollTimeout());

                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    handleRecord(record);
                    offsetCommitter.markProcessed(record);
                }
            }
        } catch (WakeupException ignored) {
            // штатное завершение: смещения фиксируются и консьюмер закрывается в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки снапшотов, обработка остановлена", e);
        } finally {
            try {
                offsetCommitter.commitProcessed();
            } finally {
                log.info("Закрываем консьюмер снапшотов");
                consumer.close();
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, SensorsSnapshotAvro> record) {
        snapshotAnalyzer.findTriggeredScenarios(record.value())
                .forEach(hubRouterClient::executeActions);
    }
}