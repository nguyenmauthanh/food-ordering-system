package com.food.ordering.system.order.service.messaging.listener.kafka;

import com.food.ordering.system.kafka.order.avro.model.PaymentStatus;
import com.food.ordering.system.kafka.producer.KafkaMessageHelper;
import com.food.ordering.system.messaging.DebeziumOp;
import com.food.ordering.system.order.service.domain.dto.message.PaymentResponse;
import com.food.ordering.system.order.service.domain.exception.OrderNotFoundException;
import com.food.ordering.system.order.service.domain.ports.input.message.listener.payment.PaymentResponseMessageListener;
import com.food.ordering.system.order.service.messaging.mapper.OrderMessagingDataMapper;
import com.food.ordering.system.order.service.messaging.payload.PaymentOrderEventPayload;
import debezium.payment.order_outbox.Envelope;
import debezium.payment.order_outbox.Value;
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

import java.math.BigDecimal;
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
class PaymentResponseKafkaListenerTest {

    private static final String ORDER_ID = UUID.randomUUID().toString();
    private static final String SAGA_ID = UUID.randomUUID().toString();
    private static final String PAYMENT_ID = UUID.randomUUID().toString();
    private static final String CUSTOMER_ID = UUID.randomUUID().toString();
    private static final String RAW_PAYLOAD = "{\"orderId\":\"" + ORDER_ID + "\"}";

    @Mock
    private PaymentResponseMessageListener paymentResponseMessageListener;

    @Mock
    private OrderMessagingDataMapper orderMessagingDataMapper;

    @Mock
    private KafkaMessageHelper kafkaMessageHelper;

    private PaymentResponseKafkaListener listener;

    @BeforeEach
    void setUp() {
        listener = new PaymentResponseKafkaListener(
                paymentResponseMessageListener,
                orderMessagingDataMapper,
                kafkaMessageHelper
        );
    }

    @Test
    @DisplayName("Ignores non-CREATE Debezium CDC events (updates, deletes, tombstones)")
    void shouldIgnoreNonCreateDebeziumEvents() {
        Envelope updateEvent = buildEnvelope(
                buildValue(PaymentStatus.COMPLETED.name()),
                buildValue(PaymentStatus.COMPLETED.name()),
                DebeziumOp.UPDATE.getValue()
        );

        Envelope deleteEvent = buildEnvelope(
                buildValue(PaymentStatus.COMPLETED.name()),
                null,
                DebeziumOp.DELETE.getValue()
        );

        listener.receive(List.of(updateEvent, deleteEvent), List.of("k1", "k2"), List.of(0, 0), List.of(1L, 2L));

        verifyNoInteractions(kafkaMessageHelper, orderMessagingDataMapper, paymentResponseMessageListener);
    }

    @Test
    @DisplayName("Delegates to paymentCompleted when Debezium CREATE event has COMPLETED status")
    void shouldProcessCompletedPaymentEvent() {
        Value after = buildValue(PaymentStatus.COMPLETED.name());
        Envelope envelope = buildCreateEnvelope(after);
        PaymentOrderEventPayload payload = buildPayload(PaymentStatus.COMPLETED.name(), List.of());
        PaymentResponse mappedResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(payload, after)).thenReturn(mappedResponse);

        listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(10L));

        verify(paymentResponseMessageListener).paymentCompleted(mappedResponse);
        verify(paymentResponseMessageListener, never()).paymentCancelled(any());
    }

    @Test
    @DisplayName("Delegates to paymentCancelled when Debezium CREATE event has FAILED or CANCELLED status")
    void shouldProcessFailedAndCancelledPaymentEvents() {
        Value failedAfter = buildValue(PaymentStatus.FAILED.name());
        Envelope failedEnvelope = buildCreateEnvelope(failedAfter);
        PaymentOrderEventPayload failedPayload = buildPayload(PaymentStatus.FAILED.name(), List.of("Insufficient credit"));
        PaymentResponse failedResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();

        Value cancelledAfter = buildValue(PaymentStatus.CANCELLED.name());
        Envelope cancelledEnvelope = buildCreateEnvelope(cancelledAfter);
        PaymentOrderEventPayload cancelledPayload = buildPayload(PaymentStatus.CANCELLED.name(), null);
        PaymentResponse cancelledResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class))
                .thenReturn(failedPayload, cancelledPayload);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(failedPayload, failedAfter))
                .thenReturn(failedResponse);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(cancelledPayload, cancelledAfter))
                .thenReturn(cancelledResponse);

        listener.receive(List.of(failedEnvelope, cancelledEnvelope), List.of("k1", "k2"), List.of(0, 0), List.of(11L, 12L));

        verify(paymentResponseMessageListener).paymentCancelled(failedResponse);
        verify(paymentResponseMessageListener).paymentCancelled(cancelledResponse);
        verify(paymentResponseMessageListener, never()).paymentCompleted(any());
    }

    @Test
    @DisplayName("Reports OptimisticLockingFailureException to the container for retry instead of dropping the message")
    void shouldReportOptimisticLockingFailureForRetry() {
        Value after = buildValue(PaymentStatus.COMPLETED.name());
        Envelope envelope = buildCreateEnvelope(after);
        PaymentOrderEventPayload payload = buildPayload(PaymentStatus.COMPLETED.name(), List.of());
        PaymentResponse mappedResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();
        OptimisticLockingFailureException conflict = new OptimisticLockingFailureException("Concurrent update");

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(payload, after)).thenReturn(mappedResponse);
        doThrow(conflict).when(paymentResponseMessageListener).paymentCompleted(mappedResponse);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(13L)));
        assertEquals(0, failure.getIndex());
        assertSame(conflict, failure.getCause());
    }

    @Test
    @DisplayName("Reports OrderNotFoundException to the container (retry, then dead-letter topic) instead of dropping it")
    void shouldReportOrderNotFoundForRetryAndDeadLetter() {
        Value after = buildValue(PaymentStatus.COMPLETED.name());
        Envelope envelope = buildCreateEnvelope(after);
        PaymentOrderEventPayload payload = buildPayload(PaymentStatus.COMPLETED.name(), List.of());
        PaymentResponse mappedResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();
        OrderNotFoundException notFound = new OrderNotFoundException("Order not found");

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(payload, after)).thenReturn(mappedResponse);
        doThrow(notFound).when(paymentResponseMessageListener).paymentCompleted(mappedResponse);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(14L)));
        assertSame(notFound, failure.getCause());
    }

    @Test
    @DisplayName("Reports the index of the failing record so earlier records in the batch are committed, not reprocessed")
    void shouldReportIndexOfFailingRecordInBatch() {
        Value okAfter = buildValue(PaymentStatus.COMPLETED.name());
        Value failingAfter = buildValue(PaymentStatus.COMPLETED.name());
        PaymentOrderEventPayload payload = buildPayload(PaymentStatus.COMPLETED.name(), List.of());
        PaymentResponse okResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();
        PaymentResponse failingResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId("other-saga").build();

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class)).thenReturn(payload);
        // Records are mapped in batch order: first the OK one, then the failing one.
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(eq(payload), any(Value.class)))
                .thenReturn(okResponse, failingResponse);
        OrderNotFoundException notFound = new OrderNotFoundException("Order not found");
        // lenient: paymentCompleted is also (legitimately) called with okResponse
        lenient().doThrow(notFound).when(paymentResponseMessageListener).paymentCompleted(failingResponse);

        BatchListenerFailedException failure = assertThrows(BatchListenerFailedException.class,
                () -> listener.receive(List.of(buildCreateEnvelope(okAfter), buildCreateEnvelope(failingAfter)),
                        List.of(SAGA_ID, SAGA_ID), List.of(0, 0), List.of(20L, 21L)));

        assertSame(notFound, failure.getCause());
        assertEquals(1, failure.getIndex());
        verify(paymentResponseMessageListener).paymentCompleted(okResponse);
    }

    @Test
    @DisplayName("Swallows PostgreSQL UNIQUE_VIOLATION (23505) DataAccessException as duplicate outbox NO-OP")
    void shouldSwallowPostgresUniqueViolationException() {
        Value after = buildValue(PaymentStatus.COMPLETED.name());
        Envelope envelope = buildCreateEnvelope(after);
        PaymentOrderEventPayload payload = buildPayload(PaymentStatus.COMPLETED.name(), List.of());
        PaymentResponse mappedResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();

        SQLException uniqueViolation = new SQLException("duplicate key value violates unique constraint", PSQLState.UNIQUE_VIOLATION.getState());
        DataIntegrityViolationException duplicateOutboxException = new DataIntegrityViolationException("Duplicate outbox", uniqueViolation);

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(payload, after)).thenReturn(mappedResponse);
        doThrow(duplicateOutboxException).when(paymentResponseMessageListener).paymentCompleted(mappedResponse);

        assertDoesNotThrow(() -> listener.receive(List.of(envelope), List.of(SAGA_ID), List.of(0), List.of(15L)));
    }

    @Test
    @DisplayName("Rethrows transient DataAccessException when root cause is not PostgreSQL UNIQUE_VIOLATION")
    void shouldRethrowNonUniqueViolationDataAccessException() {
        Value after = buildValue(PaymentStatus.COMPLETED.name());
        Envelope envelope = buildCreateEnvelope(after);
        PaymentOrderEventPayload payload = buildPayload(PaymentStatus.COMPLETED.name(), List.of());
        PaymentResponse mappedResponse = PaymentResponse.builder().orderId(ORDER_ID).sagaId(SAGA_ID).build();

        QueryTimeoutException transientDbError = new QueryTimeoutException("Database connection timed out");

        when(kafkaMessageHelper.getOrderEventPayload(RAW_PAYLOAD, PaymentOrderEventPayload.class)).thenReturn(payload);
        when(orderMessagingDataMapper.paymentResponseAvroModelToPaymentResponse(payload, after)).thenReturn(mappedResponse);
        doThrow(transientDbError).when(paymentResponseMessageListener).paymentCompleted(mappedResponse);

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

    private static Value buildValue(String paymentStatus) {
        return Value.newBuilder()
                .setId(UUID.randomUUID().toString())
                .setSagaId(SAGA_ID)
                .setCreatedAt(Instant.now().toString())
                .setType("order")
                .setPayload(RAW_PAYLOAD)
                .setPaymentStatus(paymentStatus)
                .setOutboxStatus("STARTED")
                .setVersion(1)
                .build();
    }

    private static PaymentOrderEventPayload buildPayload(String status, List<String> failureMessages) {
        return new PaymentOrderEventPayload(
                PAYMENT_ID,
                CUSTOMER_ID,
                ORDER_ID,
                new BigDecimal("150.00"),
                ZonedDateTime.now(ZoneOffset.UTC),
                status,
                failureMessages
        );
    }
}