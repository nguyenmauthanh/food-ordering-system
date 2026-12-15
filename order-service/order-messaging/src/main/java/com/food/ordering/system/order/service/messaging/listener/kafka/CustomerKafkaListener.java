package com.food.ordering.system.order.service.messaging.listener.kafka;

import com.food.ordering.system.kafka.consumer.KafkaConsumer;
import com.food.ordering.system.kafka.order.avro.model.CustomerAvroModel;
import com.food.ordering.system.order.service.domain.ports.input.message.listener.customer.CustomerMessageListener;
import com.food.ordering.system.order.service.messaging.mapper.OrderMessagingDataMapper;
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
import java.util.UUID;

@Slf4j
@Component
public class CustomerKafkaListener implements KafkaConsumer<CustomerAvroModel> {

    private final CustomerMessageListener customerMessageListener;
    private final OrderMessagingDataMapper orderMessagingDataMapper;

    public CustomerKafkaListener(CustomerMessageListener customerMessageListener,
                                 OrderMessagingDataMapper orderMessagingDataMapper) {
        this.customerMessageListener = customerMessageListener;
        this.orderMessagingDataMapper = orderMessagingDataMapper;
    }

    @Override
    @KafkaListener(id = "${kafka-consumer-config.customer-group-id}", topics = "${order-service.customer-topic-name}")
    public void receive(@Payload List<CustomerAvroModel> messages,
                        @Header(KafkaHeaders.RECEIVED_KEY) List<String> keys,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
                        @Header(KafkaHeaders.OFFSET) List<Long> offsets) {
        List<CustomerAvroModel> safeMessages = Optional.ofNullable(messages).orElseGet(List::of);

        log.info("{} number of customer create messages received with keys: {}, partitions: {} and offsets: {}",
                safeMessages.size(),
                keys,
                partitions,
                offsets);

        for (int index = 0; index < safeMessages.size(); index++) {
            try {
                projectCustomer(safeMessages.get(index));
            } catch (RuntimeException exception) {
                // Lets the container error handler retry / dead-letter only this record, not the whole batch.
                throw new BatchListenerFailedException(
                        "Failed to project customer at batch index " + index, exception, index);
            }
        }
    }

    private void projectCustomer(CustomerAvroModel customerAvroModel) {
        try {
            customerMessageListener.customerCreated(
                    orderMessagingDataMapper.customerAvroModelToCustomerModel(customerAvroModel));
        } catch (DataAccessException dataAccessException) {
            handleDataAccessException(dataAccessException, customerAvroModel.getId());
        }
    }

    private void handleDataAccessException(DataAccessException dataAccessException, UUID customerId) {
        if (isUniqueConstraintViolation(dataAccessException)) {
            // NO-OP: duplicate customer creation event in at-least-once Kafka CQRS projection flow
            log.warn("Duplicate customer creation event ignored (PostgreSQL UNIQUE_VIOLATION {}) for customer id: {}",
                    PSQLState.UNIQUE_VIOLATION.getState(), customerId);
            return;
        }
        log.error("Transient database error while projecting customer creation for customer id: {}; triggering Kafka retry",
                customerId, dataAccessException);
        throw dataAccessException;
    }

    private boolean isUniqueConstraintViolation(DataAccessException exception) {
        return exception.getRootCause() instanceof SQLException sqlException
                && PSQLState.UNIQUE_VIOLATION.getState().equals(sqlException.getSQLState());
    }
}