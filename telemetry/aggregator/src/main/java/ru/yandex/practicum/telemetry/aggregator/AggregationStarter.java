package ru.yandex.practicum.telemetry.aggregator;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaProperties;
import ru.yandex.practicum.telemetry.aggregator.kafka.SnapshotProducer;
import ru.yandex.practicum.telemetry.aggregator.service.SnapshotAggregator;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {

    private final KafkaConsumer<String, SensorEventAvro> consumer;
    private final SnapshotProducer snapshotProducer;
    private final SnapshotAggregator snapshotAggregator;
    private final KafkaProperties kafkaProperties;

    private final Map<TopicPartition, OffsetAndMetadata> processedOffsets = new HashMap<>();
    private int uncommittedCount;

    public void start() {
        registerShutdownHook();

        try {
            consumer.subscribe(List.of(kafkaProperties.getTopics().getSensors()));

            while (true) {
                ConsumerRecords<String, SensorEventAvro> records = consumer.poll(kafkaProperties.getPollTimeout());

                for (ConsumerRecord<String, SensorEventAvro> record : records) {
                    snapshotAggregator.updateState(record.value()).ifPresent(snapshotProducer::send);
                    manageOffsets(record);
                }
            }
        } catch (WakeupException ignored) {
            // штатное завершение: консьюмер и продюсер закрываются в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий от датчиков, обработка остановлена", e);
        } finally {
            try {
                snapshotProducer.flush();
                consumer.commitSync(processedOffsets);
            } finally {
                log.info("Закрываем консьюмер");
                consumer.close();
                log.info("Закрываем продюсер");
                snapshotProducer.close();
            }
        }
    }

    private void manageOffsets(ConsumerRecord<String, SensorEventAvro> record) {
        processedOffsets.put(new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1));
        uncommittedCount++;

        if (uncommittedCount >= kafkaProperties.getCommitBatchSize()) {
            snapshotProducer.flush();
            consumer.commitAsync(new HashMap<>(processedOffsets), (offsets, exception) -> {
                if (exception != null) {
                    log.warn("Не удалось зафиксировать смещения {}", offsets, exception);
                }
            });
            uncommittedCount = 0;
        }
    }

    private void registerShutdownHook() {
        Thread pollingThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                pollingThread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}