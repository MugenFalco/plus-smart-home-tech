package ru.yandex.practicum.telemetry.aggregator.kafka;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.aggregator.config.KafkaProperties;

import java.util.Properties;

@Slf4j
@Component
public class SnapshotProducer {

    private final KafkaProducer<String, SpecificRecordBase> producer;
    private final String topic;

    public SnapshotProducer(KafkaProperties kafkaProperties) {
        Properties config = new Properties();
        config.putAll(kafkaProperties.getProducer());
        this.producer = new KafkaProducer<>(config);
        this.topic = kafkaProperties.getTopics().getSnapshots();
    }

    public void send(SensorsSnapshotAvro snapshot) {
        ProducerRecord<String, SpecificRecordBase> record = new ProducerRecord<>(
                topic, null, snapshot.getTimestamp().toEpochMilli(), snapshot.getHubId(), snapshot);

        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Не удалось отправить снапшот хаба {} в топик {}", snapshot.getHubId(), topic, exception);
            } else {
                log.debug("Снапшот хаба {} отправлен в топик {} [partition={}, offset={}]",
                        snapshot.getHubId(), topic, metadata.partition(), metadata.offset());
            }
        });
    }

    public void flush() {
        producer.flush();
    }

    public void close() {
        producer.close();
    }
}