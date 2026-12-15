package com.food.ordering.system.order.service.domain;

import com.food.ordering.system.domain.outbox.OutboxStatus;
import com.food.ordering.system.domain.saga.SagaConstants;
import com.food.ordering.system.domain.saga.SagaStatus;
import com.food.ordering.system.domain.valueobject.*;
import com.food.ordering.system.order.service.domain.dto.message.PaymentResponse;
import com.food.ordering.system.order.service.domain.entity.Order;
import com.food.ordering.system.order.service.domain.entity.OrderItem;
import com.food.ordering.system.order.service.domain.entity.Product;
import com.food.ordering.system.order.service.domain.event.OrderPaidEvent;
import com.food.ordering.system.order.service.domain.exception.OrderDomainException;
import com.food.ordering.system.order.service.domain.mapper.OrderDataMapper;
import com.food.ordering.system.order.service.domain.outbox.model.approval.OrderApprovalOutboxMessage;
import com.food.ordering.system.order.service.domain.outbox.model.approval.OrderApprovalOutboxPayload;
import com.food.ordering.system.order.service.domain.outbox.model.payment.OrderPaymentOutboxMessage;
import com.food.ordering.system.order.service.domain.outbox.model.payment.OrderPaymentOutboxPayload;
import com.food.ordering.system.order.service.domain.outbox.scheduler.approval.ApprovalOutboxHelper;
import com.food.ordering.system.order.service.domain.outbox.scheduler.payment.PaymentOutboxHelper;
import com.food.ordering.system.order.service.domain.valueobject.OrderItemId;
import com.food.ordering.system.order.service.domain.valueobject.StreetAddress;
import com.food.ordering.system.order.service.domain.valueobject.TrackingId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.food.ordering.system.domain.DomainConstants.UTC;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderPaymentSagaTest {

    private static final UUID SAGA_ID = UUID.randomUUID();
    private static final UUID ORDER_ID = UUID.randomUUID();
    private static final UUID PAYMENT_ID = UUID.randomUUID();
    private static final UUID CUSTOMER_ID = UUID.randomUUID();
    private static final UUID RESTAURANT_ID = UUID.randomUUID();
    private static final BigDecimal PRICE = new BigDecimal("100.00");

    @Mock
    private OrderDomainService orderDomainService;
    @Mock
    private OrderSagaHelper orderSagaHelper;
    @Mock
    private PaymentOutboxHelper paymentOutboxHelper;
    @Mock
    private ApprovalOutboxHelper approvalOutboxHelper;
    @Mock
    private OrderDataMapper orderDataMapper;

    @InjectMocks
    private OrderPaymentSaga orderPaymentSaga;

    @Captor
    private ArgumentCaptor<OrderPaymentOutboxMessage> paymentOutboxCaptor;
    @Captor
    private ArgumentCaptor<OrderApprovalOutboxMessage> approvalOutboxCaptor;

    private Order order;
    private OrderPaymentOutboxMessage paymentOutboxMessage;

    @BeforeEach
    void setUp() {
        order = buildOrder(OrderStatus.PENDING);
        paymentOutboxMessage = OrderPaymentOutboxMessage.builder()
                .id(UUID.randomUUID())
                .sagaId(SAGA_ID)
                .createdAt(ZonedDateTime.now(ZoneId.of(UTC)))
                .type(SagaConstants.ORDER_SAGA_NAME)
                .payload(mock(OrderPaymentOutboxPayload.class))
                .orderStatus(OrderStatus.PENDING)
                .sagaStatus(SagaStatus.STARTED)
                .outboxStatus(OutboxStatus.COMPLETED)
                .version(0)
                .build();
    }

    @Test
    @DisplayName("process: completes payment, updates payment outbox to PROCESSING and creates STARTED approval outbox message")
    void shouldCompletePaymentAndCreateApprovalOutboxMessageWhenSagaIsStarted() {
        PaymentResponse response = buildPaymentResponse(PaymentStatus.COMPLETED, List.of());
        OrderPaidEvent paidEvent = new OrderPaidEvent(order, ZonedDateTime.now(ZoneId.of(UTC)));
        OrderApprovalOutboxPayload approvalPayload = mock(OrderApprovalOutboxPayload.class);

        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(SAGA_ID, SagaStatus.STARTED))
                .thenReturn(Optional.of(paymentOutboxMessage));
        when(orderSagaHelper.findOrder(ORDER_ID.toString())).thenReturn(order);
        when(orderDomainService.payOrder(order)).thenAnswer(invocation -> {
            order.pay();
            return paidEvent;
        });
        when(orderSagaHelper.orderStatusToSagaStatus(OrderStatus.PAID)).thenReturn(SagaStatus.PROCESSING);
        when(orderDataMapper.orderPaidEventToOrderApprovalOutboxPayload(paidEvent)).thenReturn(approvalPayload);

        orderPaymentSaga.process(response);

        verify(orderSagaHelper).saveOrder(order);
        verify(paymentOutboxHelper).save(paymentOutboxCaptor.capture());
        verify(approvalOutboxHelper).saveApprovalOutboxMessage(
                eq(approvalPayload),
                eq(OrderStatus.PAID),
                eq(SagaStatus.PROCESSING),
                eq(OutboxStatus.STARTED),
                eq(SAGA_ID)
        );

        OrderPaymentOutboxMessage savedPaymentOutbox = paymentOutboxCaptor.getValue();
        assertAll("Updated payment outbox state after payment completion",
                () -> assertEquals(OrderStatus.PAID, order.getOrderStatus()),
                () -> assertEquals(OrderStatus.PAID, savedPaymentOutbox.getOrderStatus()),
                () -> assertEquals(SagaStatus.PROCESSING, savedPaymentOutbox.getSagaStatus()),
                () -> assertNotNull(savedPaymentOutbox.getProcessedAt())
        );
    }

    @Test
    @DisplayName("process: skips duplicate payment response gracefully when outbox message is already processed (idempotency)")
    void shouldSkipProcessingWhenPaymentOutboxMessageAlreadyProcessed() {
        PaymentResponse duplicateResponse = buildPaymentResponse(PaymentStatus.COMPLETED, List.of());
        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(SAGA_ID, SagaStatus.STARTED))
                .thenReturn(Optional.empty());

        orderPaymentSaga.process(duplicateResponse);

        verifyNoInteractions(orderSagaHelper, orderDomainService, approvalOutboxHelper, orderDataMapper);
        verify(paymentOutboxHelper, never()).save(any());
    }

    @Test
    @DisplayName("rollback (FAILED): cancels PENDING order and updates payment outbox to COMPENSATED without touching approval outbox")
    void shouldCancelOrderAndCompensatePaymentOutboxWhenPaymentFails() {
        List<String> failureMessages = List.of("Insufficient credit");
        PaymentResponse failedResponse = buildPaymentResponse(PaymentStatus.FAILED, failureMessages);

        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(
                SAGA_ID, SagaStatus.STARTED, SagaStatus.PROCESSING))
                .thenReturn(Optional.of(paymentOutboxMessage));
        when(orderSagaHelper.findOrder(ORDER_ID.toString())).thenReturn(order);
        doAnswer(invocation -> {
            order.cancel(failureMessages);
            return null;
        }).when(orderDomainService).cancelOrder(order, failureMessages);
        when(orderSagaHelper.orderStatusToSagaStatus(OrderStatus.CANCELLED)).thenReturn(SagaStatus.COMPENSATED);

        orderPaymentSaga.rollback(failedResponse);

        verify(orderSagaHelper).saveOrder(order);
        verify(paymentOutboxHelper).save(paymentOutboxCaptor.capture());
        verifyNoInteractions(approvalOutboxHelper);

        OrderPaymentOutboxMessage savedPaymentOutbox = paymentOutboxCaptor.getValue();
        assertAll("Compensated state after FAILED payment",
                () -> assertEquals(OrderStatus.CANCELLED, order.getOrderStatus()),
                () -> assertEquals(failureMessages, order.getFailureMessages()),
                () -> assertEquals(OrderStatus.CANCELLED, savedPaymentOutbox.getOrderStatus()),
                () -> assertEquals(SagaStatus.COMPENSATED, savedPaymentOutbox.getSagaStatus()),
                () -> assertNotNull(savedPaymentOutbox.getProcessedAt())
        );
    }

    @Test
    @DisplayName("rollback (CANCELLED): completes compensation for CANCELLING order and updates both payment and approval outbox")
    void shouldCompleteCompensationAndUpdateBothOutboxesWhenPaymentCancellationIsConfirmed() {
        Order cancellingOrder = buildOrder(OrderStatus.CANCELLING);
        paymentOutboxMessage.setSagaStatus(SagaStatus.PROCESSING);
        paymentOutboxMessage.setOrderStatus(OrderStatus.CANCELLING);

        OrderApprovalOutboxMessage approvalOutboxMessage = OrderApprovalOutboxMessage.builder()
                .id(UUID.randomUUID())
                .sagaId(SAGA_ID)
                .createdAt(ZonedDateTime.now(ZoneId.of(UTC)))
                .type(SagaConstants.ORDER_SAGA_NAME)
                .payload(mock(OrderApprovalOutboxPayload.class))
                .orderStatus(OrderStatus.CANCELLING)
                .sagaStatus(SagaStatus.COMPENSATING)
                .outboxStatus(OutboxStatus.COMPLETED)
                .version(0)
                .build();

        List<String> failureMessages = List.of("Restaurant rejected order");
        PaymentResponse cancelledResponse = buildPaymentResponse(PaymentStatus.CANCELLED, failureMessages);

        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(
                SAGA_ID, SagaStatus.PROCESSING))
                .thenReturn(Optional.of(paymentOutboxMessage));
        when(orderSagaHelper.findOrder(ORDER_ID.toString())).thenReturn(cancellingOrder);
        doAnswer(invocation -> {
            cancellingOrder.cancel(failureMessages);
            return null;
        }).when(orderDomainService).cancelOrder(cancellingOrder, failureMessages);
        when(orderSagaHelper.orderStatusToSagaStatus(OrderStatus.CANCELLED)).thenReturn(SagaStatus.COMPENSATED);
        when(approvalOutboxHelper.getApprovalOutboxMessageBySagaIdAndSagaStatus(SAGA_ID, SagaStatus.COMPENSATING))
                .thenReturn(Optional.of(approvalOutboxMessage));

        orderPaymentSaga.rollback(cancelledResponse);

        verify(orderSagaHelper).saveOrder(cancellingOrder);
        verify(paymentOutboxHelper).save(paymentOutboxCaptor.capture());
        verify(approvalOutboxHelper).save(approvalOutboxCaptor.capture());

        OrderPaymentOutboxMessage savedPaymentOutbox = paymentOutboxCaptor.getValue();
        OrderApprovalOutboxMessage savedApprovalOutbox = approvalOutboxCaptor.getValue();

        assertAll("Compensated state across Order, PaymentOutbox and ApprovalOutbox",
                () -> assertEquals(OrderStatus.CANCELLED, cancellingOrder.getOrderStatus()),
                () -> assertEquals(OrderStatus.CANCELLED, savedPaymentOutbox.getOrderStatus()),
                () -> assertEquals(SagaStatus.COMPENSATED, savedPaymentOutbox.getSagaStatus()),
                () -> assertNotNull(savedPaymentOutbox.getProcessedAt()),
                () -> assertEquals(OrderStatus.CANCELLED, savedApprovalOutbox.getOrderStatus()),
                () -> assertEquals(SagaStatus.COMPENSATED, savedApprovalOutbox.getSagaStatus()),
                () -> assertNotNull(savedApprovalOutbox.getProcessedAt())
        );
    }

    @Test
    @DisplayName("rollback (FAILED while CANCELLING): refund failed -> order CANCELLATION_FAILED, both outboxes FAILED, never CANCELLED")
    void shouldMarkCancellationFailedWhenRefundFails() {
        Order cancellingOrder = buildOrder(OrderStatus.CANCELLING);
        paymentOutboxMessage.setSagaStatus(SagaStatus.PROCESSING);
        paymentOutboxMessage.setOrderStatus(OrderStatus.CANCELLING);
        OrderApprovalOutboxMessage approvalOutboxMessage = OrderApprovalOutboxMessage.builder()
                .id(UUID.randomUUID())
                .sagaId(SAGA_ID)
                .createdAt(ZonedDateTime.now(ZoneId.of(UTC)))
                .type(SagaConstants.ORDER_SAGA_NAME)
                .payload(mock(OrderApprovalOutboxPayload.class))
                .orderStatus(OrderStatus.CANCELLING)
                .sagaStatus(SagaStatus.COMPENSATING)
                .outboxStatus(OutboxStatus.COMPLETED)
                .version(0)
                .build();
        List<String> failureMessages = List.of("Refund rejected by payment provider");
        PaymentResponse refundFailedResponse = buildPaymentResponse(PaymentStatus.FAILED, failureMessages);

        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(
                SAGA_ID, SagaStatus.STARTED, SagaStatus.PROCESSING))
                .thenReturn(Optional.of(paymentOutboxMessage));
        when(orderSagaHelper.findOrder(ORDER_ID.toString())).thenReturn(cancellingOrder);
        doAnswer(invocation -> {
            cancellingOrder.failCancellation(failureMessages);
            return null;
        }).when(orderDomainService).failOrderCancellation(cancellingOrder, failureMessages);
        when(orderSagaHelper.orderStatusToSagaStatus(OrderStatus.CANCELLATION_FAILED)).thenReturn(SagaStatus.FAILED);
        when(approvalOutboxHelper.getApprovalOutboxMessageBySagaIdAndSagaStatus(SAGA_ID, SagaStatus.COMPENSATING))
                .thenReturn(Optional.of(approvalOutboxMessage));

        orderPaymentSaga.rollback(refundFailedResponse);

        verify(orderDomainService, never()).cancelOrder(any(), any());
        verify(orderSagaHelper).saveOrder(cancellingOrder);
        verify(paymentOutboxHelper).save(paymentOutboxCaptor.capture());
        verify(approvalOutboxHelper).save(approvalOutboxCaptor.capture());

        assertAll("Refund failure must be visible, not reported as a successful cancellation",
                () -> assertEquals(OrderStatus.CANCELLATION_FAILED, cancellingOrder.getOrderStatus()),
                () -> assertEquals(failureMessages, cancellingOrder.getFailureMessages()),
                () -> assertEquals(OrderStatus.CANCELLATION_FAILED, paymentOutboxCaptor.getValue().getOrderStatus()),
                () -> assertEquals(SagaStatus.FAILED, paymentOutboxCaptor.getValue().getSagaStatus()),
                () -> assertEquals(OrderStatus.CANCELLATION_FAILED, approvalOutboxCaptor.getValue().getOrderStatus()),
                () -> assertEquals(SagaStatus.FAILED, approvalOutboxCaptor.getValue().getSagaStatus())
        );
    }

    @Test
    @DisplayName("rollback (CANCELLED): throws OrderDomainException when approval outbox message in COMPENSATING is missing")
    void shouldThrowExceptionWhenApprovalOutboxMessageIsMissingDuringCancellationRollback() {
        Order cancellingOrder = buildOrder(OrderStatus.CANCELLING);
        paymentOutboxMessage.setSagaStatus(SagaStatus.PROCESSING);
        PaymentResponse cancelledResponse = buildPaymentResponse(PaymentStatus.CANCELLED, List.of("Rejected"));

        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(SAGA_ID, SagaStatus.PROCESSING))
                .thenReturn(Optional.of(paymentOutboxMessage));
        when(orderSagaHelper.findOrder(ORDER_ID.toString())).thenReturn(cancellingOrder);
        when(orderSagaHelper.orderStatusToSagaStatus(any())).thenReturn(SagaStatus.COMPENSATED);
        when(approvalOutboxHelper.getApprovalOutboxMessageBySagaIdAndSagaStatus(SAGA_ID, SagaStatus.COMPENSATING))
                .thenReturn(Optional.empty());

        OrderDomainException exception = assertThrows(OrderDomainException.class,
                () -> orderPaymentSaga.rollback(cancelledResponse));

        assertTrue(exception.getMessage().contains(SagaStatus.COMPENSATING.name()));
        verify(approvalOutboxHelper, never()).save(any());
    }

    @Test
    @DisplayName("rollback: skips duplicate rollback message gracefully when outbox message is already compensated (idempotency)")
    void shouldSkipRollbackWhenPaymentOutboxMessageAlreadyCompensated() {
        PaymentResponse duplicateRollback = buildPaymentResponse(PaymentStatus.FAILED, List.of("Duplicate failure"));
        when(paymentOutboxHelper.getPaymentOutboxMessageBySagaIdAndSagaStatus(
                SAGA_ID, SagaStatus.STARTED, SagaStatus.PROCESSING))
                .thenReturn(Optional.empty());

        orderPaymentSaga.rollback(duplicateRollback);

        verifyNoInteractions(orderSagaHelper, orderDomainService, approvalOutboxHelper, orderDataMapper);
        verify(paymentOutboxHelper, never()).save(any());
    }

    private PaymentResponse buildPaymentResponse(PaymentStatus status, List<String> failureMessages) {
        return PaymentResponse.builder()
                .id(UUID.randomUUID().toString())
                .sagaId(SAGA_ID.toString())
                .paymentId(PAYMENT_ID.toString())
                .customerId(CUSTOMER_ID.toString())
                .orderId(ORDER_ID.toString())
                .price(PRICE)
                .createdAt(Instant.now())
                .paymentStatus(status)
                .failureMessages(failureMessages)
                .build();
    }

    private Order buildOrder(OrderStatus status) {
        return Order.builder()
                .orderId(new OrderId(ORDER_ID))
                .customerId(new CustomerId(CUSTOMER_ID))
                .restaurantId(new RestaurantId(RESTAURANT_ID))
                .deliveryAddress(new StreetAddress(UUID.randomUUID(), "123 Main Street", "10001", "New York"))
                .price(new Money(PRICE))
                .items(List.of(OrderItem.builder()
                        .orderItemId(new OrderItemId(1L))
                        .product(new Product(new ProductId(UUID.randomUUID()), "Product 1", new Money(PRICE)))
                        .price(new Money(PRICE))
                        .quantity(1)
                        .subTotal(new Money(PRICE))
                        .build()))
                .trackingId(new TrackingId(UUID.randomUUID()))
                .orderStatus(status)
                .failureMessages(new ArrayList<>())
                .build();
    }
}