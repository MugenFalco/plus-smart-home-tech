package ru.yandex.practicum.telemetry.analyzer.processor;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.client.HubRouterClient;
import ru.yandex.practicum.telemetry.analyzer.config.KafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.service.SnapshotAnalyzer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
        Map<TopicPartition, OffsetAndMetadata> processedOffsets = new HashMap<>();

        try {
            consumer.subscribe(List.of(kafkaProperties.getTopics().getSnapshots()));

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records =
                        consumer.poll(kafkaProperties.getPollTimeout());

                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    handleRecord(record);

                    TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                    OffsetAndMetadata offset = new OffsetAndMetadata(record.offset() + 1);
                    processedOffsets.put(partition, offset);
                    consumer.commitAsync(Map.of(partition, offset), (offsets, exception) -> {
                        if (exception != null) {
                            log.warn("Не удалось зафиксировать смещения {}", offsets, exception);
                        }
                    });
                }
            }
        } catch (WakeupException ignored) {
            // штатное завершение: консьюмер закрывается в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки снапшотов", e);
        } finally {
            try {
                consumer.commitSync(processedOffsets);
            } finally {
                log.info("Закрываем консьюмер снапшотов");
                consumer.close();
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, SensorsSnapshotAvro> record) {
        try {
            snapshotAnalyzer.findTriggeredScenarios(record.value())
                    .forEach(hubRouterClient::executeActions);
        } catch (Exception e) {
            log.error("Не удалось обработать снапшот хаба {}", record.value().getHubId(), e);
        }
    }
}