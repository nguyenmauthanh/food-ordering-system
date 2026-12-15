package com.food.ordering.system.order.service.domain;

import com.food.ordering.system.domain.outbox.OutboxStatus;
import com.food.ordering.system.domain.valueobject.OrderStatus;
import com.food.ordering.system.domain.valueobject.PaymentStatus;
import com.food.ordering.system.order.service.domain.dto.message.PaymentResponse;
import com.food.ordering.system.order.service.domain.entity.Order;
import com.food.ordering.system.order.service.domain.event.OrderPaidEvent;
import com.food.ordering.system.order.service.domain.exception.OrderDomainException;
import com.food.ordering.system.order.service.domain.mapper.OrderDataMapper;
import com.food.ordering.system.order.service.domain.outbox.model.approval.OrderApprovalOutboxMessage;
import com.food.ordering.system.order.service.domain.outbox.model.payment.OrderPaymentOutboxMessage;
import com.food.ordering.system.order.service.domain.outbox.scheduler.approval.ApprovalOutboxHelper;
import com.food.ordering.system.order.service.domain.outbox.scheduler.payment.PaymentOutboxHelper;
import com.food.ordering.system.domain.saga.SagaStatus;
import com.food.ordering.system.domain.saga.SagaStep;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.UUID;

import static com.food.ordering.system.domain.DomainConstants.UTC;

@Slf4j
@Component
public class OrderPaymentSaga implements SagaStep<PaymentResponse> {

    private final OrderDomainService orderDomainService;
    private final OrderSagaHelper orderSagaHelper;
    private final PaymentOutboxHelper paymentOutboxHelper;
    private final ApprovalOutboxHelper approvalOutboxHelper;
    private final OrderDataMapper orderDataMapper;

    public OrderPaymentSaga(OrderDomainService orderDomainService,
                            OrderSagaHelper orderSagaHelper,
                            PaymentOutboxHelper paymentOutboxHelper,
                            ApprovalOutboxHelper approvalOutboxHelper,
                            OrderDataMapper orderDataMapper) {
        this.orderDomainService = orderDomainService;
        this.orderSagaHelper = orderSagaHelper;
        this.paymentOutboxHelper = paymentOutboxHelper;
        this.approvalOutboxHelper = approvalOutboxHelper;
        this.orderDataMapper = orderDataMapper;
    }

    @Override
    @Transactional
    public void process(PaymentResponse paymentResponse) {
        paymentOutboxHelper
                .getPaymentOutboxMessageBySagaIdAndSagaStatus(
                        UUID.fromString(paymentResponse.getSagaId()),
                        SagaStatus.STARTED)
                .ifPresentOrElse(
                        orderPaymentOutboxMessage -> {
                            OrderPaidEvent domainEvent = completePaymentForOrder(paymentResponse);

                            SagaStatus sagaStatus = orderSagaHelper.orderStatusToSagaStatus(domainEvent.getOrder().getOrderStatus());

                            paymentOutboxHelper.save(getUpdatedOutboxMessage(orderPaymentOutboxMessage,
                                    domainEvent.getOrder().getOrderStatus(),
                                    sagaStatus));

                            approvalOutboxHelper.saveApprovalOutboxMessage(
                                    orderDataMapper.orderPaidEventToOrderApprovalOutboxPayload(domainEvent),
                                    domainEvent.getOrder().getOrderStatus(),
                                    sagaStatus,
                                    OutboxStatus.STARTED,
                                    UUID.fromString(paymentResponse.getSagaId()));
                            log.info("Order with id: {} is paid", domainEvent.getOrder().getId().getValue());
                        },
                        //idempotency check, if message not present coz probably duplicated, we skip processing gracefully
                        () -> log.info("An outbox message with saga id: {} is already processed", paymentResponse.getSagaId())
                );

    }

    @Override
    @Transactional
    public void rollback(PaymentResponse paymentResponse) {
        paymentOutboxHelper
                .getPaymentOutboxMessageBySagaIdAndSagaStatus(
                        UUID.fromString(paymentResponse.getSagaId()),
                        getCurrentSagaStatus(paymentResponse.getPaymentStatus()))
                .ifPresentOrElse(
                        orderPaymentOutboxMessage -> {
                            Order order = orderSagaHelper.findOrder(paymentResponse.getOrderId());
                            // CANCELLING means the restaurant rejected an already paid order and this response
                            // answers the refund request; otherwise it answers the initial payment request.
                            boolean refundResponse = order.getOrderStatus() == OrderStatus.CANCELLING;
                            rollbackPaymentForOrder(paymentResponse, order, refundResponse);
                            SagaStatus sagaStatus = orderSagaHelper.orderStatusToSagaStatus(order.getOrderStatus());

                            paymentOutboxHelper.save(getUpdatedOutboxMessage(orderPaymentOutboxMessage,
                                    order.getOrderStatus(),
                                    sagaStatus));

                            if (refundResponse) {
                                // Close the compensating approval step too: COMPENSATED if refunded,
                                // FAILED if the refund failed.
                                approvalOutboxHelper.save(getUpdatedApprovalOutboxMessage(paymentResponse.getSagaId(),
                                        order.getOrderStatus(),
                                        sagaStatus));

                            }
                            log.info("Order with id: {} is {}", order.getId().getValue(), order.getOrderStatus());
                        },
                        //idempotency check, if message not present coz probably duplicated, we skip processing gracefully
                        () -> log.info("An outbox message with saga id: {} is already roll backed!", paymentResponse.getSagaId())
                );
    }

    private OrderPaidEvent completePaymentForOrder(PaymentResponse paymentResponse) {
        log.info("Completing payment for order with id: {}", paymentResponse.getOrderId());
        Order order = orderSagaHelper.findOrder(paymentResponse.getOrderId());
        OrderPaidEvent domainEvent = orderDomainService.payOrder(order);
        orderSagaHelper.saveOrder(order);
        return domainEvent;
    }

    private OrderPaymentOutboxMessage getUpdatedOutboxMessage(OrderPaymentOutboxMessage orderPaymentOutboxMessage,
                                                              OrderStatus orderStatus,
                                                              SagaStatus sagaStatus) {
        orderPaymentOutboxMessage.setProcessedAt(ZonedDateTime.now(ZoneId.of(UTC)));
        orderPaymentOutboxMessage.setOrderStatus(orderStatus);
        orderPaymentOutboxMessage.setSagaStatus(sagaStatus);
        return orderPaymentOutboxMessage;
    }

    private SagaStatus[] getCurrentSagaStatus(PaymentStatus paymentStatus) {
        return switch (paymentStatus) {
            case COMPLETED -> new SagaStatus[]{SagaStatus.STARTED};
            case CANCELLED -> new SagaStatus[]{SagaStatus.PROCESSING};
            case FAILED -> new SagaStatus[]{SagaStatus.STARTED, SagaStatus.PROCESSING};
        };
    }

    private void rollbackPaymentForOrder(PaymentResponse paymentResponse, Order order, boolean refundResponse) {
        if (refundResponse && paymentResponse.getPaymentStatus() == PaymentStatus.FAILED) {
            // The customer was charged but could not be refunded: never report this order as CANCELLED.
            orderDomainService.failOrderCancellation(order, paymentResponse.getFailureMessages());
        } else {
            log.info("Cancelling order with id: {}", paymentResponse.getOrderId());
            orderDomainService.cancelOrder(order, paymentResponse.getFailureMessages());
        }
        orderSagaHelper.saveOrder(order);
    }

    private OrderApprovalOutboxMessage getUpdatedApprovalOutboxMessage(String sagaId, OrderStatus orderStatus, SagaStatus sagaStatus) {
        return approvalOutboxHelper.getApprovalOutboxMessageBySagaIdAndSagaStatus(UUID.fromString(sagaId),
                        SagaStatus.COMPENSATING)
                .map(
                        orderApprovalOutboxMessage -> {
                            orderApprovalOutboxMessage.setProcessedAt(ZonedDateTime.now(ZoneId.of(UTC)));
                            orderApprovalOutboxMessage.setOrderStatus(orderStatus);
                            orderApprovalOutboxMessage.setSagaStatus(sagaStatus);
                            return orderApprovalOutboxMessage;
                        }
                ).orElseThrow(() -> new OrderDomainException("Approval outbox message could not found in " +
                        SagaStatus.COMPENSATING.name() + " status")
                );
    }

}
