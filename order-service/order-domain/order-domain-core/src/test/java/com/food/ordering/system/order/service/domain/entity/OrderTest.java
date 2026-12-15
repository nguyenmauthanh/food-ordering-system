package com.food.ordering.system.order.service.domain.entity;

import com.food.ordering.system.domain.exception.DomainValidationException;
import com.food.ordering.system.domain.valueobject.*;
import com.food.ordering.system.order.service.domain.exception.OrderDomainException;
import com.food.ordering.system.order.service.domain.valueobject.OrderItemId;
import com.food.ordering.system.order.service.domain.valueobject.StreetAddress;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class OrderTest {

    private static final CustomerId CUSTOMER_ID = new CustomerId(UUID.fromString("11111111-1111-1111-1111-111111111111"));
    private static final RestaurantId RESTAURANT_ID = new RestaurantId(UUID.fromString("22222222-2222-2222-2222-222222222222"));
    private static final ProductId PRODUCT_ONE_ID = new ProductId(UUID.fromString("33333333-3333-3333-3333-333333333333"));
    private static final ProductId PRODUCT_TWO_ID = new ProductId(UUID.fromString("44444444-4444-4444-4444-444444444444"));
    private static final StreetAddress DELIVERY_ADDRESS = new StreetAddress(
            UUID.fromString("55555555-5555-5555-5555-555555555555"),
            "Via Roma 10",
            "55064",
            "Lucca"
    );

    @Test
    void shouldRejectInvalidStructuralArgumentsOnBuild() {
        assertAll(
                () -> assertThrows(DomainValidationException.class, () -> validOrderBuilder().customerId(null).build()),
                () -> assertThrows(DomainValidationException.class, () -> validOrderBuilder().restaurantId(null).build()),
                () -> assertThrows(DomainValidationException.class, () -> validOrderBuilder().deliveryAddress(null).build()),
                () -> assertThrows(DomainValidationException.class, () -> validOrderBuilder().price(null).build()),
                () -> assertThrows(DomainValidationException.class, () -> validOrderBuilder().items(null).build()),
                () -> assertThrows(DomainValidationException.class, () -> validOrderBuilder().items(Collections.emptyList()).build())
        );
    }

    @Test
    void shouldExposeUnmodifiableItemsCollection() {
        Order order = validOrderBuilder().build();

        assertThrows(UnsupportedOperationException.class, () -> order.getItems().clear());
    }

    @Test
    void shouldInitializeOrderWithGeneratedIdsPendingStatusAndSequentialItemIds() {
        Order order = validOrderBuilder().build();

        order.initializeOrder();

        assertAll(
                () -> assertNotNull(order.getId()),
                () -> assertNotNull(order.getTrackingId()),
                () -> assertEquals(OrderStatus.PENDING, order.getOrderStatus()),
                () -> assertEquals(2, order.getItems().size()),
                () -> assertEquals(new OrderItemId(1L), order.getItems().get(0).getId()),
                () -> assertEquals(order.getId(), order.getItems().get(0).getOrderId()),
                () -> assertEquals(new OrderItemId(2L), order.getItems().get(1).getId()),
                () -> assertEquals(order.getId(), order.getItems().get(1).getOrderId())
        );
    }

    @Test
    void shouldValidateValidInitialOrderWithoutErrors() {
        Order order = validOrderBuilder().build();

        order.validateOrder();
    }

    @Test
    void shouldRejectValidationWhenOrderIsAlreadyInitialized() {
        Order withStatus = validOrderBuilder().orderStatus(OrderStatus.PENDING).build();
        Order withId = validOrderBuilder().orderId(new OrderId(UUID.randomUUID())).build();

        assertAll(
                () -> assertThrows(OrderDomainException.class, withStatus::validateOrder),
                () -> assertThrows(OrderDomainException.class, withId::validateOrder)
        );
    }

    @Test
    void shouldRejectValidationWhenTotalPriceIsZeroOrNegative() {
        Order zeroTotal = validOrderBuilder().price(Money.ZERO).build();
        Order negativeTotal = validOrderBuilder().price(new Money(new BigDecimal("-5.00"))).build();

        assertAll(
                () -> assertThrows(OrderDomainException.class, zeroTotal::validateOrder),
                () -> assertThrows(OrderDomainException.class, negativeTotal::validateOrder)
        );
    }

    @Test
    void shouldRejectValidationWhenItemPriceDoesNotMatchProductOrTotalDoesNotMatchSum() {
        OrderItem invalidItemPrice = OrderItem.builder()
                .product(new Product(PRODUCT_ONE_ID, "Margherita", new Money(new BigDecimal("10.00"))))
                .quantity(2)
                .price(new Money(new BigDecimal("9.00")))
                .subTotal(new Money(new BigDecimal("18.00")))
                .build();
        Order orderWithInvalidItem = validOrderBuilder()
                .price(new Money(new BigDecimal("18.00")))
                .items(List.of(invalidItemPrice))
                .build();

        Order orderWithMismatchedTotal = validOrderBuilder()
                .price(new Money(new BigDecimal("99.00")))
                .build();

        assertAll(
                () -> assertThrows(OrderDomainException.class, orderWithInvalidItem::validateOrder),
                () -> assertThrows(OrderDomainException.class, orderWithMismatchedTotal::validateOrder)
        );
    }

    @Test
    void shouldTransitionThroughHappyPathPendingPaidApproved() {
        Order order = validOrderBuilder().build();
        order.initializeOrder();

        order.pay();
        assertEquals(OrderStatus.PAID, order.getOrderStatus());

        order.approve();
        assertEquals(OrderStatus.APPROVED, order.getOrderStatus());
    }

    @Test
    void shouldTransitionThroughInitCancelAndCancelAccumulatingSanitizedFailureMessages() {
        Order order = validOrderBuilder().build();
        order.initializeOrder();
        order.pay();

        order.initCancel(Arrays.asList("Payment gateway timeout", "", "   ", null));
        assertEquals(OrderStatus.CANCELLING, order.getOrderStatus());

        order.cancel(List.of("Customer aborted retry", ""));
        assertAll(
                () -> assertEquals(OrderStatus.CANCELLED, order.getOrderStatus()),
                () -> assertEquals(List.of("Payment gateway timeout", "Customer aborted retry"), order.getFailureMessages()),
                () -> assertThrows(UnsupportedOperationException.class, () -> order.getFailureMessages().clear())
        );
    }

    @Test
    void shouldAllowDirectCancelFromPendingStateWithNullMessages() {
        Order order = validOrderBuilder().build();
        order.initializeOrder();

        order.cancel(null);

        assertAll(
                () -> assertEquals(OrderStatus.CANCELLED, order.getOrderStatus()),
                () -> assertTrue(order.getFailureMessages().isEmpty())
        );
    }

    @Test
    void shouldMoveCancellingOrderToCancellationFailedWhenRefundFails() {
        Order order = validOrderBuilder().build();
        order.initializeOrder();
        order.pay();
        order.initCancel(List.of("Restaurant rejected order"));

        order.failCancellation(List.of("Refund rejected"));

        assertAll(
                () -> assertEquals(OrderStatus.CANCELLATION_FAILED, order.getOrderStatus()),
                () -> assertEquals(List.of("Restaurant rejected order", "Refund rejected"), order.getFailureMessages()),
                // terminal: neither a later cancel nor a second failure may hide the problem
                () -> assertThrows(OrderDomainException.class, () -> order.cancel(List.of())),
                () -> assertThrows(OrderDomainException.class, () -> order.failCancellation(List.of())));
    }

    @Test
    void shouldRejectCancellationFailureUnlessOrderIsCancelling() {
        Order pendingOrder = validOrderBuilder().build();
        pendingOrder.initializeOrder();
        Order paidOrder = validOrderBuilder().build();
        paidOrder.initializeOrder();
        paidOrder.pay();

        assertAll(
                () -> assertThrows(OrderDomainException.class, () -> pendingOrder.failCancellation(List.of("x"))),
                () -> assertThrows(OrderDomainException.class, () -> paidOrder.failCancellation(List.of("x"))));
    }

    @Test
    void shouldRejectIllegalStateTransitions() {
        Order pendingOrder = validOrderBuilder().build();
        pendingOrder.initializeOrder();

        Order approvedOrder = validOrderBuilder().build();
        approvedOrder.initializeOrder();
        approvedOrder.pay();
        approvedOrder.approve();

        assertAll(
                () -> assertThrows(OrderDomainException.class, pendingOrder::approve),
                () -> assertThrows(OrderDomainException.class, () -> pendingOrder.initCancel(List.of("reason"))),
                () -> assertThrows(OrderDomainException.class, approvedOrder::pay),
                () -> assertThrows(OrderDomainException.class, () -> approvedOrder.cancel(List.of("reason")))
        );
    }

    private static Order.Builder validOrderBuilder() {
        OrderItem firstItem = OrderItem.builder()
                .product(new Product(PRODUCT_ONE_ID, "Margherita", new Money(new BigDecimal("10.00"))))
                .quantity(2)
                .price(new Money(new BigDecimal("10.00")))
                .subTotal(new Money(new BigDecimal("20.00")))
                .build();
        OrderItem secondItem = OrderItem.builder()
                .product(new Product(PRODUCT_TWO_ID, "Tiramisu", new Money(new BigDecimal("5.50"))))
                .quantity(1)
                .price(new Money(new BigDecimal("5.50")))
                .subTotal(new Money(new BigDecimal("5.50")))
                .build();

        return Order.builder()
                .customerId(CUSTOMER_ID)
                .restaurantId(RESTAURANT_ID)
                .deliveryAddress(DELIVERY_ADDRESS)
                .price(new Money(new BigDecimal("25.50")))
                .items(List.of(firstItem, secondItem));
    }
}