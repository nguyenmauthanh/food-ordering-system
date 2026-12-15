package com.food.ordering.system.order.service.messaging.listener.kafka;

import com.food.ordering.system.kafka.order.avro.model.CustomerAvroModel;
import com.food.ordering.system.order.service.domain.dto.message.CustomerModel;
import com.food.ordering.system.order.service.domain.ports.input.message.listener.customer.CustomerMessageListener;
import com.food.ordering.system.order.service.messaging.mapper.OrderMessagingDataMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.postgresql.util.PSQLState;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CustomerKafkaListenerTest {

    private static final UUID CUSTOMER_ID = UUID.randomUUID();
    private static final String USERNAME = "user";
    private static final String FIRST_NAME = "John";
    private static final String LAST_NAME = "Doe";

    @Mock
    private CustomerMessageListener customerMessageListener;

    @Mock
    private OrderMessagingDataMapper orderMessagingDataMapper;

    private CustomerKafkaListener listener;

    @BeforeEach
    void setUp() {
        listener = new CustomerKafkaListener(customerMessageListener, orderMessagingDataMapper);
    }

    @Test
    @DisplayName("Delegates each CustomerAvroModel in batch to customerCreated")
    void shouldProcessCustomerCreatedEvents() {
        CustomerAvroModel avroModel = buildAvroModel();
        CustomerModel domainModel = CustomerModel.builder()
                .id(CUSTOMER_ID.toString())
                .username(USERNAME)
                .firstName(FIRST_NAME)
                .lastName(LAST_NAME)
                .build();

        when(orderMessagingDataMapper.customerAvroModelToCustomerModel(avroModel)).thenReturn(domainModel);

        listener.receive(List.of(avroModel), List.of(CUSTOMER_ID.toString()), List.of(0), List.of(1L));

        verify(customerMessageListener).customerCreated(domainModel);
    }

    @Test
    @SuppressWarnings("DataFlowIssue")
    @DisplayName("Handles null message list defensively without throwing NullPointerException")
    void shouldHandleNullMessagesGracefully() {
        assertDoesNotThrow(() -> listener.receive(null, List.of(), List.of(), List.of()));

        verifyNoInteractions(orderMessagingDataMapper, customerMessageListener);
    }

    @Test
    @DisplayName("Swallows PostgreSQL UNIQUE_VIOLATION (23505) DataAccessException as idempotent CQRS projection NO-OP")
    void shouldSwallowPostgresUniqueViolationException() {
        CustomerAvroModel avroModel = buildAvroModel();
        CustomerModel domainModel = CustomerModel.builder().id(CUSTOMER_ID.toString()).build();

        SQLException uniqueViolation = new SQLException("duplicate key value violates unique constraint", PSQLState.UNIQUE_VIOLATION.getState());
        DataIntegrityViolationException duplicateCustomerException = new DataIntegrityViolationException("Duplicate customer", uniqueViolation);

        when(orderMessagingDataMapper.customerAvroModelToCustomerModel(avroModel)).thenReturn(domainModel);
        doThrow(duplicateCustomerException).when(customerMessageListener).customerCreated(domainModel);

        assertDoesNotThrow(() -> listener.receive(List.of(avroModel), List.of(CUSTOMER_ID.toString()), List.of(0), List.of(2L)));
    }

    @Test
    @DisplayName("Rethrows transient DataAccessException when root cause is not PostgreSQL UNIQUE_VIOLATION")
    void shouldRethrowNonUniqueViolationDataAccessException() {
        CustomerAvroModel avroModel = buildAvroModel();
        CustomerModel domainModel = CustomerModel.builder().id(CUSTOMER_ID.toString()).build();

        QueryTimeoutException transientDbError = new QueryTimeoutException("Database connection timed out");

        when(orderMessagingDataMapper.customerAvroModelToCustomerModel(avroModel)).thenReturn(domainModel);
        doThrow(transientDbError).when(customerMessageListener).customerCreated(domainModel);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(avroModel), List.of(CUSTOMER_ID.toString()), List.of(0), List.of(3L)));
        assertEquals(0, failure.getIndex());
        assertSame(transientDbError, failure.getCause());
    }

    private static CustomerAvroModel buildAvroModel() {
        return CustomerAvroModel.newBuilder()
                .setId(CUSTOMER_ID)
                .setUsername(USERNAME)
                .setFirstName(FIRST_NAME)
                .setLastName(LAST_NAME)
                .build();
    }
}