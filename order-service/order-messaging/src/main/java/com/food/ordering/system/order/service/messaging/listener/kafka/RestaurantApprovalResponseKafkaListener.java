package com.food.ordering.system.order.service.messaging.listener.kafka;

import com.food.ordering.system.kafka.consumer.KafkaConsumer;
import com.food.ordering.system.kafka.order.avro.model.OrderApprovalStatus;
import com.food.ordering.system.kafka.producer.KafkaMessageHelper;
import com.food.ordering.system.messaging.DebeziumOp;
import com.food.ordering.system.order.service.domain.ports.input.message.listener.restaurantapproval.RestaurantApprovalResponseMessageListener;
import com.food.ordering.system.order.service.messaging.mapper.OrderMessagingDataMapper;
import com.food.ordering.system.order.service.messaging.payload.RestaurantOrderEventPayload;
import debezium.restaurant.order_outbox.Envelope;
import debezium.restaurant.order_outbox.Value;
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
public class RestaurantApprovalResponseKafkaListener implements KafkaConsumer<Envelope> {

    private final RestaurantApprovalResponseMessageListener restaurantApprovalResponseMessageListener;
    private final OrderMessagingDataMapper orderMessagingDataMapper;
    private final KafkaMessageHelper kafkaMessageHelper;

    public RestaurantApprovalResponseKafkaListener(RestaurantApprovalResponseMessageListener restaurantApprovalResponseMessageListener,
                                                   OrderMessagingDataMapper orderMessagingDataMapper,
                                                   KafkaMessageHelper kafkaMessageHelper) {
        this.restaurantApprovalResponseMessageListener = restaurantApprovalResponseMessageListener;
        this.orderMessagingDataMapper = orderMessagingDataMapper;
        this.kafkaMessageHelper = kafkaMessageHelper;
    }

    @KafkaListener(id = "${kafka-consumer-config.restaurant-approval-consumer-group-id}",
            topics = "${order-service.restaurant-approval-response-topic-name}")
    @Override
    public void receive(@Payload List<Envelope> messages,
                        @Header(KafkaHeaders.RECEIVED_KEY) List<String> keys,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
                        @Header(KafkaHeaders.OFFSET) List<Long> offsets) {
        log.info("{} number of restaurant approval responses received!",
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
                // Not swallowed any more: retried by the container error handler (the saga's outbox idempotency
                // check makes a genuine duplicate a no-op), then dead-lettered if it keeps failing.
                throw new BatchListenerFailedException(
                        "Failed to process restaurant approval response at batch index " + index, exception, index);
            }
        }
    }

    private void process(Envelope avroModel) {
        log.info("Incoming message in RestaurantApprovalResponseKafkaListener: {}", avroModel);
        Value restaurantApprovalResponseAvroModel = avroModel.getAfter();
        RestaurantOrderEventPayload restaurantOrderEventPayload = kafkaMessageHelper
                .getOrderEventPayload(restaurantApprovalResponseAvroModel.getPayload(),
                        RestaurantOrderEventPayload.class);
        try {
            if (OrderApprovalStatus.APPROVED.name().equals(restaurantOrderEventPayload.orderApprovalStatus())) {
                log.info("Processing approved for order id: {}", restaurantOrderEventPayload.orderId());
                restaurantApprovalResponseMessageListener.orderApproved(
                        orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(
                                restaurantOrderEventPayload, restaurantApprovalResponseAvroModel));
            } else if (OrderApprovalStatus.REJECTED.name().equals(restaurantOrderEventPayload.orderApprovalStatus())) {
                String failureMessages = String.join(FAILURE_MESSAGE_DELIMITER,
                        Optional.ofNullable(restaurantOrderEventPayload.failureMessages()).orElseGet(List::of));
                log.info("Processing rejected for order id: {}, with failure messages: {}",
                        restaurantOrderEventPayload.orderId(), failureMessages);
                restaurantApprovalResponseMessageListener.orderRejected(
                        orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(
                                restaurantOrderEventPayload, restaurantApprovalResponseAvroModel));
            }
        } catch (DataAccessException dataAccessException) {
            handleDataAccessException(dataAccessException, restaurantOrderEventPayload.orderId());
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
        log.error("Transient database error while processing restaurant approval response for order id: {}; triggering Kafka retry",
                orderId, dataAccessException);
        throw dataAccessException;
    }

    private boolean isUniqueConstraintViolation(DataAccessException exception) {
        return exception.getRootCause() instanceof SQLException sqlException
                && PSQLState.UNIQUE_VIOLATION.getState().equals(sqlException.getSQLState());
    }
}