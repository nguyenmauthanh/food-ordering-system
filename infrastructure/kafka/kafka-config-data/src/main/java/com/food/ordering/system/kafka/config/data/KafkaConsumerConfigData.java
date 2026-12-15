package com.food.ordering.system.kafka.config.data;


import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Data
@Configuration
@ConfigurationProperties(prefix = "kafka-consumer-config")
public class KafkaConsumerConfigData {
    private String keyDeserializer;
    private String valueDeserializer;
    private String autoOffsetReset;
    private String specificAvroReaderKey;
    private String specificAvroReader;
    private Boolean batchListener;
    private Boolean autoStartup;
    private Integer concurrencyLevel;
    private Integer sessionTimeoutMs;
    private Integer heartbeatIntervalMs;
    private Integer maxPollIntervalMs;
    private Long pollTimeoutMs;
    private Integer maxPollRecords;
    private Integer maxPartitionFetchBytesDefault;
    private Integer maxPartitionFetchBytesBoostFactor;
    /** Retries of a failing record before it is sent to the dead-letter topic. */
    private Integer retryMaxAttempts = 3;
    private Long retryInitialIntervalMs = 1000L;
    private Double retryMultiplier = 2.0;
    private Long retryMaxIntervalMs = 10000L;
    /** Dead-letter topic name = source topic + this suffix. */
    private String deadLetterTopicSuffix = ".DLT";
}
