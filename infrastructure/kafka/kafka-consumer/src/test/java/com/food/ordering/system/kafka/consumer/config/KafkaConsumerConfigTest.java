package com.food.ordering.system.kafka.consumer.config;

import com.food.ordering.system.kafka.config.data.KafkaConfigData;
import com.food.ordering.system.kafka.config.data.KafkaConsumerConfigData;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.SendResult;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class KafkaConsumerConfigTest {

    @Test
    @DisplayName("A failing record is retried first, then published to <topic>.DLT once retries are exhausted")
    @SuppressWarnings("unchecked")
    void shouldRetryThenPublishToDeadLetterTopic() {
        KafkaConsumerConfigData consumerConfigData = new KafkaConsumerConfigData();
        consumerConfigData.setRetryMaxAttempts(1);
        consumerConfigData.setRetryInitialIntervalMs(1L);
        KafkaConsumerConfig<String, SpecificRecordBase> config =
                new KafkaConsumerConfig<>(new KafkaConfigData(), consumerConfigData);

        KafkaOperations<Object, Object> template = mock(KafkaOperations.class);
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        ObjectProvider<KafkaOperations<Object, Object>> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(template);

        CommonErrorHandler errorHandler = config.kafkaListenerErrorHandler(provider);
        List<Exception> recoveryFailures = new ArrayList<>();
        ((DefaultErrorHandler) errorHandler).setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
            }

            @Override
            public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
                recoveryFailures.add(failure);
            }
        });

        ConsumerRecord<Object, Object> record =
                new ConsumerRecord<>("debezium.payment.order_outbox", 2, 42L, "key", "value");
        IllegalStateException failure = new IllegalStateException("order not found");
        Consumer<Object, Object> consumer = consumerInGroup();
        MessageListenerContainer container = mock(MessageListenerContainer.class);

        boolean handledOnFirstFailure = errorHandler.handleOne(failure, record, consumer, container);
        verify(template, never()).send(any(ProducerRecord.class));
        boolean handledOnSecondFailure = errorHandler.handleOne(failure, record, consumer, container);

        ArgumentCaptor<ProducerRecord<Object, Object>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(template).send(sent.capture());
        assertAll(
                () -> assertFalse(handledOnFirstFailure, "first failure must be retried, not dead-lettered"),
                () -> assertTrue(handledOnSecondFailure, "record must count as recovered so its offset is committed"),
                () -> assertEquals(List.of(), recoveryFailures),
                () -> assertEquals("debezium.payment.order_outbox.DLT", sent.getValue().topic()),
                () -> assertNull(sent.getValue().partition(), "partition is left to the producer"),
                () -> assertEquals("value", sent.getValue().value()),
                () -> assertNotNull(sent.getValue().headers().lastHeader("kafka_dlt-exception-message")));
    }

    @SuppressWarnings("unchecked")
    private static Consumer<Object, Object> consumerInGroup() {
        Consumer<Object, Object> consumer = mock(Consumer.class);
        // DeadLetterPublishingRecoverer records the original consumer group in a header.
        when(consumer.groupMetadata()).thenReturn(new ConsumerGroupMetadata("payment-topic-consumer"));
        return consumer;
    }
}
