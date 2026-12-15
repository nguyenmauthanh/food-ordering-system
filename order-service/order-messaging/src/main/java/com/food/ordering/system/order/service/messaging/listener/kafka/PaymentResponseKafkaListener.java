package com.food.ordering.system.order.service.messaging.listener.kafka;

import com.food.ordering.system.kafka.consumer.KafkaConsumer;
import com.food.ordering.system.kafka.order.avro.model.PaymentStatus;
import com.food.ordering.system.kafka.producer.KafkaMessageHelper;
import com.food.ordering.system.messaging.DebeziumOp;
import com.food.ordering.system.order.service.domain.ports.input.message.listener.payment.PaymentResponseMessageListener;
import com.food.ordering.system.order.service.messaging.mapper.OrderMessagingDataMapper;
import com.food.ordering.system.order.service.messaging.payload.PaymentOrderEventPayload;
import debezium.payment.order_outbox.Envelope;
import debezium.payment.order_outbox.Value;
import lombok.extern.slf4j.Slf4j;
import org.postgresql.util.PSQLState;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

import static com.food.ordering.system.order.service.domain.entity.Order.FAILURE_MESSAGE_DELIMITER;

@Slf4j
@Component
public class PaymentResponseKafkaListener implements KafkaConsumer<Envelope> {

    private final PaymentResponseMessageListener paymentResponseMessageListener;
    private final OrderMessagingDataMapper orderMessagingDataMapper;
    private final KafkaMessageHelper kafkaMessageHelper;

    public PaymentResponseKafkaListener(PaymentResponseMessageListener paymentResponseMessageListener,
                                        OrderMessagingDataMapper orderMessagingDataMapper,
                                        KafkaMessageHelper kafkaMessageHelper) {
        this.paymentResponseMessageListener = paymentResponseMessageListener;
        this.orderMessagingDataMapper = orderMessagingDataMapper;
        this.kafkaMessageHelper = kafkaMessageHelper;
    }

    @Override
    @KafkaListener(id = "${kafka-consumer-config.payment-consumer-group-id}", topics = "${order-service.payment-response-topic-name}")
    public void receive(@Payload List<Envelope> messages,
                        @Header(KafkaHeaders.RECEIVED_KEY) List<String> keys,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
                        @Header(KafkaHeaders.OFFSET) List<Long> offsets) {
        log.info("{} number of payment responses received!",
                messages.stream()
                        .filter(this::isDebeziumCreateEvent)
                        .count());

        for (int index = 0; index < messages.size(); index++) {
            Envelope avroModel = messages.get(index);
            if (!isDebeziumCreateEvent(avroModel)) {
                continue;
            }
            try {
                process(avroModel);
            } catch (RuntimeException exception) {
                // Optimistic-lock conflicts, a missing order or transient DB errors are no longer swallowed:
                // the container error handler retries this record (the saga's outbox idempotency check turns a
                // genuine duplicate into a no-op on retry) and dead-letters it if it keeps failing.
                // The index makes it commit the records before this one and retry from here only.
                throw new BatchListenerFailedException(
                        "Failed to process payment response at batch index " + index, exception, index);
            }
        }
    }

    private void process(Envelope avroModel) {
        log.info("Incoming message in PaymentResponseKafkaListener: {}", avroModel);
        Value paymentResponseAvroModel = avroModel.getAfter();
        PaymentOrderEventPayload paymentOrderEventPayload = kafkaMessageHelper
                .getOrderEventPayload(paymentResponseAvroModel.getPayload(),
                        PaymentOrderEventPayload.class);
        try {
            if (PaymentStatus.COMPLETED.name().equals(paymentResponseAvroModel.getPaymentStatus())) {
                log.info("Processing successful payment for order id: {}", paymentOrderEventPayload.orderId());
                paymentResponseMessageListener.paymentCompleted(
                        orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(
                                paymentOrderEventPayload, paymentResponseAvroModel));
            } else if (PaymentStatus.CANCELLED.name().equals(paymentResponseAvroModel.getPaymentStatus()) ||
                    PaymentStatus.FAILED.name().equals(paymentResponseAvroModel.getPaymentStatus())) {
                String failureMessages = String.join(FAILURE_MESSAGE_DELIMITER,
                        Optional.ofNullable(paymentOrderEventPayload.failureMessages()).orElseGet(List::of));
                log.info("Processing unsuccessful payment for order id: {}, with failure messages: {}",
                        paymentOrderEventPayload.orderId(), failureMessages);
                paymentResponseMessageListener.paymentCancelled(
                        orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(
                                paymentOrderEventPayload, paymentResponseAvroModel));
            }
        } catch (DataAccessException dataAccessException) {
            handleDataAccessException(dataAccessException, paymentOrderEventPayload.orderId());
        }
    }

    private boolean isDebeziumCreateEvent(Envelope envelope) {
        return envelope.getBefore() == null
                && DebeziumOp.CREATE.getValue().equals(envelope.getOp());
    }

    private void handleDataAccessException(DataAccessException dataAccessException, String orderId) {
        if (isUniqueConstraintViolation(dataAccessException)) {
            // NO-OP: duplicate outbox delivery in at-least-once Kafka/Debezium flow
            log.warn("Duplicate outbox event ignored (PostgreSQL UNIQUE_VIOLATION {}) for order id: {}",
                    PSQLState.UNIQUE_VIOLATION.getState(), orderId);
            return;
        }
        log.error("Transient database error while processing payment response for order id: {}; triggering Kafka retry",
                orderId, dataAccessException);
        throw dataAccessException;
    }

    private boolean isUniqueConstraintViolation(DataAccessException exception) {
        return exception.getRootCause() instanceof SQLException sqlException
                && PSQLState.UNIQUE_VIOLATION.getState().equals(sqlException.getSQLState());
    }
}