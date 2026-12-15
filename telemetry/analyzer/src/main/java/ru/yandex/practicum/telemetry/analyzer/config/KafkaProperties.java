package ru.yandex.practicum.telemetry.analyzer.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.Map;

@Getter
@Setter
@ConfigurationProperties(prefix = "analyzer.kafka")
public class KafkaProperties {

    private Topics topics;
    private Duration pollTimeout;
    private int commitBatchSize;
    private Map<String, String> hubConsumer;
    private Map<String, String> snapshotConsumer;

    @Getter
    @Setter
    public static class Topics {

        private String hubs;
        private String snapshots;
    }
}