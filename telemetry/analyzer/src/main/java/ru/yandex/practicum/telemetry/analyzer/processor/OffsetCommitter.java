package ru.yandex.practicum.telemetry.analyzer.processor;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.HashMap;
import java.util.Map;

@Slf4j
final class OffsetCommitter {

    private final Consumer<?, ?> consumer;
    private final int batchSize;
    private final Map<TopicPartition, OffsetAndMetadata> processedOffsets = new HashMap<>();
    private int uncommittedCount;

    OffsetCommitter(Consumer<?, ?> consumer, int batchSize) {
        this.consumer = consumer;
        this.batchSize = batchSize;
    }

    void markProcessed(ConsumerRecord<?, ?> record) {
        processedOffsets.put(new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1));
        uncommittedCount++;

        if (uncommittedCount >= batchSize) {
            consumer.commitAsync(new HashMap<>(processedOffsets), (offsets, exception) -> {
                if (exception != null) {
                    log.warn("Не удалось зафиксировать смещения {}", offsets, exception);
                }
            });
            uncommittedCount = 0;
        }
    }

    void commitProcessed() {
        consumer.commitSync(processedOffsets);
    }
}