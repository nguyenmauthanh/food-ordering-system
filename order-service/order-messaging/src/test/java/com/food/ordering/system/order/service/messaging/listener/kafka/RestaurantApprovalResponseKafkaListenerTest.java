package com.food.ordering.system.order.service.messaging.listener.kafka;

import com.food.ordering.system.kafka.order.avro.model.OrderApprovalStatus;
import com.food.ordering.system.kafka.producer.KafkaMessageHelper;
import com.food.ordering.system.messaging.DebeziumOp;
import com.food.ordering.system.order.service.domain.dto.message.RestaurantApprovalResponse;
import com.food.ordering.system.order.service.domain.exception.OrderNotFoundException;
import com.food.ordering.system.order.service.domain.ports.input.message.listener.restaurantapproval.RestaurantApprovalResponseMessageListener;
import com.food.ordering.system.order.service.messaging.mapper.OrderMessagingDataMapper;
import com.food.ordering.system.order.service.messaging.payload.RestaurantOrderEventPayload;
import debezium.restaurant.order_outbox.Envelope;
import debezium.restaurant.order_outbox.Value;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.postgresql.util.PSQLState;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.kafka.listener.BatchListenerFailedException;

import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RestaurantApprovalResponseKafkaListenerTest {

    private static final String ORDER_ID = UUID.randomUUID().toString();
    private static final String SAGA_ID = UUID.randomUUID().toString();
    private static final String RESTAURANT_ID = UUID.randomUUID().toString();
    private static final String RAW_PAYLOAD = "{\"orderId\":\"" + ORDER_ID + "\"}";

    @Mock
    private RestaurantApprovalResponseMessageListener restaurantApprovalResponseMessageListener;

    @Mock
    private OrderMessagingDataMapper orderMessagingDataMapper;

    @Mock
    private KafkaMessageHelper kafkaMessageHelper;

    private RestaurantApprovalResponseKafkaListener listener;

    @BeforeEach
    void setUp() {
        listener = new RestaurantApprovalResponseKafkaListener(
                restaurantApprovalResponseMessageListener,
                orderMessagingDataMapper,
                kafkaMessageHelper
        );
    }

    @Test
    @DisplayName("Ignores non-CREATE Debezium CDC events (updates, deletes, tombstones)")
    void shouldIgnoreNonCreateDebeziumEvents() {
        Envelope updateEvent = buildEnvelope(
                buildValue(OrderApprovalStatus.APPROVED.name()),
                buildValue(OrderApprovalStatus.APPROVED.name()),
                DebeziumOp.UPDATE.getValue()
        );

        Envelope deleteEvent = buildEnvelope(
                buildValue(OrderApprovalStatus.APPROVED.name()),
                null,
                DebeziumOp.DELETE.getValue()
        );

        listener.receive(List.of(updateEvent, deleteEvent), List.of("k1", "k2"), List.of(0, 0), List.of(1L, 2L));

        verifyNoInteractions(kafkaMessageHelper, orderMessagingDataMapper, restaurantApprovalResponseMessageListener);
    }

    @Test
    @DisplayName("Delegates to orderApproved when Debezium CREATE event has APPROVED status")
    void shouldProcessApprovedRestaurantEvent() {
        Value after = buildValue(OrderApprovalStatus.APPROVED.name());
        Envelope envelope = buildCreateEnvelope(after);
        RestaurantOrderEventPayload payload = buildPayload(OrderApprovalStatus.APPROVED.name(), List.of());
        RestaurantApprovalResponse mappedResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, RestaurantOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(payload, after))
                .thenReturn(mappedResponse);

        listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(10L));

        verify(restaurantApprovalResponseMessageListener).orderApproved(mappedResponse);
        verify(restaurantApprovalResponseMessageListener, never()).orderRejected(any());
    }

    @Test
    @DisplayName("Delegates to orderRejected when Debezium CREATE event has REJECTED status (including null failureMessages)")
    void shouldProcessRejectedRestaurantEvents() {
        Value rejectedAfter = buildValue(OrderApprovalStatus.REJECTED.name());
        Envelope rejectedEnvelope = buildCreateEnvelope(rejectedAfter);
        RestaurantOrderEventPayload rejectedPayload = buildPayload(OrderApprovalStatus.REJECTED.name(), List.of("Product out of stock"));
        RestaurantApprovalResponse rejectedResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        Value rejectedNullListAfter = buildValue(OrderApprovalStatus.REJECTED.name());
        Envelope rejectedNullListEnvelope = buildCreateEnvelope(rejectedNullListAfter);
        RestaurantOrderEventPayload rejectedNullListPayload = buildPayload(OrderApprovalStatus.REJECTED.name(), null);
        RestaurantApprovalResponse rejectedNullListResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, RestaurantOrderEventPayload.class))
                .thenReturn(rejectedPayload, rejectedNullListPayload);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(rejectedPayload, rejectedAfter))
                .thenReturn(rejectedResponse);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(rejectedNullListPayload, rejectedNullListAfter))
                .thenReturn(rejectedNullListResponse);

        listener.receive(List.of(rejectedEnvelope, rejectedNullListEnvelope), List.of("k1", "k2"), List.of(0, 0), List.of(11L, 12L));

        verify(restaurantApprovalResponseMessageListener).orderRejected(rejectedResponse);
        verify(restaurantApprovalResponseMessageListener).orderRejected(rejectedNullListResponse);
        verify(restaurantApprovalResponseMessageListener, never()).orderApproved(any());
    }

    @Test
    @DisplayName("Reports OptimisticLockingFailureException to the container for retry instead of dropping the message")
    void shouldReportOptimisticLockingFailureForRetry() {
        Value after = buildValue(OrderApprovalStatus.APPROVED.name());
        Envelope envelope = buildCreateEnvelope(after);
        RestaurantOrderEventPayload payload = buildPayload(OrderApprovalStatus.APPROVED.name(), List.of());
        RestaurantApprovalResponse mappedResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, RestaurantOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(payload, after))
                .thenReturn(mappedResponse);
        OptimisticLockingFailureException conflict = new OptimisticLockingFailureException("Concurrent update");
        doThrow(conflict).when(restaurantApprovalResponseMessageListener).orderApproved(mappedResponse);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(13L)));
        assertEquals(0, failure.getIndex());
        assertSame(conflict, failure.getCause());
    }

    @Test
    @DisplayName("Reports OrderNotFoundException to the container (retry, then dead-letter topic) instead of dropping it")
    void shouldReportOrderNotFoundForRetryAndDeadLetter() {
        Value after = buildValue(OrderApprovalStatus.APPROVED.name());
        Envelope envelope = buildCreateEnvelope(after);
        RestaurantOrderEventPayload payload = buildPayload(OrderApprovalStatus.APPROVED.name(), List.of());
        RestaurantApprovalResponse mappedResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, RestaurantOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(payload, after))
                .thenReturn(mappedResponse);
        OrderNotFoundException notFound = new OrderNotFoundException("Order not found");
        doThrow(notFound).when(restaurantApprovalResponseMessageListener).orderApproved(mappedResponse);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(14L)));
        assertSame(notFound, failure.getCause());
    }

    @Test
    @DisplayName("Swallows PostgreSQL UNIQUE_VIOLATION (23505) DataAccessException as duplicate outbox NO-OP")
    void shouldSwallowPostgresUniqueViolationException() {
        Value after = buildValue(OrderApprovalStatus.APPROVED.name());
        Envelope envelope = buildCreateEnvelope(after);
        RestaurantOrderEventPayload payload = buildPayload(OrderApprovalStatus.APPROVED.name(), List.of());
        RestaurantApprovalResponse mappedResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        SQLException uniqueViolation = new SQLException("duplicate key value violates unique constraint", PSQLState.UNIQUE_VIOLATION.getState());
        DataIntegrityViolationException duplicateOutboxException = new DataIntegrityViolationException("Duplicate outbox", uniqueViolation);

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, RestaurantOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(payload, after))
                .thenReturn(mappedResponse);
        doThrow(duplicateOutboxException).when(restaurantApprovalResponseMessageListener).orderApproved(mappedResponse);

        assertDoesNotThrow(() -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(15L)));
    }

    @Test
    @DisplayName("Rethrows transient DataAccessException when root cause is not PostgreSQL UNIQUE_VIOLATION")
    void shouldRethrowNonUniqueViolationDataAccessException() {
        Value after = buildValue(OrderApprovalStatus.APPROVED.name());
        Envelope envelope = buildCreateEnvelope(after);
        RestaurantOrderEventPayload payload = buildPayload(OrderApprovalStatus.APPROVED.name(), List.of());
        RestaurantApprovalResponse mappedResponse = RestaurantApprovalResponse.builder()
                .orderId(ORDER_ID)
                .sagaId(SAGA_ID)
                .build();

        QueryTimeoutException transientDbError = new QueryTimeoutException("Database connection timed out");

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, RestaurantOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.restaurantApprovalResponseAvroModelToRestaurantApprovalResponse(payload, after))
                .thenReturn(mappedResponse);
        doThrow(transientDbError).when(restaurantApprovalResponseMessageListener).orderApproved(mappedResponse);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(16L)));
        assertSame(transientDbError, failure.getCause());
    }

    private static Envelope buildCreateEnvelope(Value after) {
        return buildEnvelope(null, after, DebeziumOp.CREATE.getValue());
    }

    private static Envelope buildEnvelope(Value before, Value after, String op) {
        return new Envelope(before, after, null, null, op, Instant.now().toEpochMilli(), null, null);
    }

    private static Value buildValue(String orderApprovalStatus) {
        return Value.newBuilder()
                .setId(UUID.randomUUID().toString())
                .setSagaId(SAGA_ID)
                .setCreatedAt(Instant.now().toString())
                .setType("order")
                .setPayload(RAW_PAYLOAD)
                .setApprovalStatus(orderApprovalStatus)
                .setOutboxStatus("STARTED")
                .setVersion(1)
                .build();
    }

    private static RestaurantOrderEventPayload buildPayload(String status, List<String> failureMessages) {
        return new RestaurantOrderEventPayload(
                ORDER_ID,
                RESTAURANT_ID,
                ZonedDateTime.now(ZoneOffset.UTC),
                status,
                failureMessages
        );
    }
}