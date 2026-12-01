package ru.yandex.practicum.telemetry.analyzer.config;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.Properties;

@Configuration
public class KafkaClientConfig {

    @Bean(destroyMethod = "")
    public KafkaConsumer<String, HubEventAvro> hubEventConsumer(KafkaProperties kafkaProperties) {
        Properties config = new Properties();
        config.putAll(kafkaProperties.getHubConsumer());
        return new KafkaConsumer<>(config);
    }

    @Bean(destroyMethod = "")
    public KafkaConsumer<String, SensorsSnapshotAvro> snapshotConsumer(KafkaProperties kafkaProperties) {
        Properties config = new Properties();
        config.putAll(kafkaProperties.getSnapshotConsumer());
        return new KafkaConsumer<>(config);
    }
}