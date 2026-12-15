package com.food.ordering.system.order.service.domain.entity;

import com.food.ordering.system.domain.entity.AggregateRoot;
import com.food.ordering.system.domain.exception.DomainValidationException;
import com.food.ordering.system.domain.valueobject.*;
import com.food.ordering.system.order.service.domain.exception.OrderDomainException;
import com.food.ordering.system.order.service.domain.valueobject.OrderItemId;
import com.food.ordering.system.order.service.domain.valueobject.StreetAddress;
import com.food.ordering.system.order.service.domain.valueobject.TrackingId;

import java.util.*;

public class Order extends AggregateRoot<OrderId> {

    public static final String FAILURE_MESSAGE_DELIMITER = ",";

    private final CustomerId customerId;
    private final RestaurantId restaurantId;
    private final StreetAddress deliveryAddress;
    private final Money price;
    private final List<OrderItem> items;

    private TrackingId trackingId;
    private OrderStatus orderStatus;
    private List<String> failureMessages;

    private OrderPreferences orderPreferences;

    public void initializeOrder() {
        setId(new OrderId(UUID.randomUUID()));
        trackingId = new TrackingId(UUID.randomUUID());
        orderStatus = OrderStatus.PENDING;
        initializeOrderItems();
    }

    public void validateOrder() {
        validateInitialOrder();
        validateTotalPrice();
        validateItemsPrice();
    }

    public void pay() {
        if (orderStatus != OrderStatus.PENDING)
            throw new OrderDomainException("Order status is not in correct state for pay operation!");
        orderStatus = OrderStatus.PAID;
    }

    public void approve() {
        if (orderStatus != OrderStatus.PAID)
            throw new OrderDomainException("Order status is not in correct state for approve operation!");
        orderStatus = OrderStatus.APPROVED;
    }

    public void initCancel(List<String> failureMessages) {
        if (orderStatus != OrderStatus.PAID)
            throw new OrderDomainException("Order status is not in correct state for initCancel operation!");
        orderStatus = OrderStatus.CANCELLING;
        updateFailureMessages(failureMessages);
    }

    private void updateFailureMessages(List<String> failureMessages) {
        if (failureMessages == null) {
            return;
        }
        if (this.failureMessages == null) {
            this.failureMessages = new ArrayList<>();
        }
        this.failureMessages.addAll(failureMessages.stream()
                .filter(Objects::nonNull)
                .filter(message -> !message.isBlank())
                .toList());
    }

    /**
     * The refund requested by {@link #initCancel} failed: the order cannot reach CANCELLED and must be resolved
     * manually.
     */
    public void failCancellation(List<String> failureMessages) {
        if (orderStatus != OrderStatus.CANCELLING)
            throw new OrderDomainException("Order status is not in correct state for failCancellation operation!");
        orderStatus = OrderStatus.CANCELLATION_FAILED;
        updateFailureMessages(failureMessages);
    }

    public void cancel(List<String> failureMessages) {
        if (!(orderStatus == OrderStatus.PENDING || orderStatus == OrderStatus.CANCELLING))
            throw new OrderDomainException("Order status is not in correct state for cancel operation!");
        orderStatus = OrderStatus.CANCELLED;
        updateFailureMessages(failureMessages);
    }

    public void updateOrderPreferences(OrderPreferences orderPreferences) {
        this.orderPreferences = orderPreferences;
    }

    private void initializeOrderItems() {
        long itemId = 1;
        for (OrderItem orderItem : items) orderItem.initializeOrderItem(getId(), new OrderItemId(itemId++));
    }

    private void validateInitialOrder() {
        if (orderStatus != null || getId() != null)
            throw new OrderDomainException("Order is not in correct state for initialization!");
    }

    private void validateTotalPrice() {
        if (price == null || !price.isGreaterThanZero())
            throw new OrderDomainException("Total price must be greater than zero!");
    }

    private void validateItemsPrice() {
        Money orderItemsTotal = items.stream().map(orderItem -> {
            validateOrderItemPrice(orderItem);
            return orderItem.getSubTotal();
        }).reduce(Money.ZERO, Money::add);

        if (!price.equals(orderItemsTotal))
            throw new OrderDomainException(String.format("Total price: %.2f is not equal to Order items total: %.2f!",
                    price.getAmount(), orderItemsTotal.getAmount()));
    }

    private void validateOrderItemPrice(OrderItem orderItem) {
        if (!orderItem.isPriceValid())
            throw new OrderDomainException(String.format("Order item price: %.2f is not valid for product: %s",
                    orderItem.getPrice().getAmount(), orderItem.getProduct().getId().getValue()));
    }

    private Order(Builder builder) {
        super.setId(builder.orderId);
        customerId = requireNonNull(builder.customerId, "CustomerId cannot be null");
        restaurantId = requireNonNull(builder.restaurantId, "RestaurantId cannot be null");
        deliveryAddress = requireNonNull(builder.deliveryAddress, "DeliveryAddress cannot be null");
        price = requireNonNull(builder.price, "Price cannot be null");
        items = requireNonEmptyItems(builder.items);
        trackingId = builder.trackingId;
        orderStatus = builder.orderStatus;
        failureMessages = new ArrayList<>();
        updateFailureMessages(builder.failureMessages);
        orderPreferences = builder.orderPreferences;
    }

    private static <T> T requireNonNull(T value, String message) {
        if (value == null) {
            throw new DomainValidationException(message);
        }
        return value;
    }

    private static List<OrderItem> requireNonEmptyItems(List<OrderItem> items) {
        if (items == null || items.isEmpty()) {
            throw new DomainValidationException("Order items cannot be null or empty");
        }
        return List.copyOf(items);
    }

    public static Builder builder() {
        return new Builder();
    }

    public CustomerId getCustomerId() {
        return customerId;
    }

    public RestaurantId getRestaurantId() {
        return restaurantId;
    }

    public StreetAddress getDeliveryAddress() {
        return deliveryAddress;
    }

    public Money getPrice() {
        return price;
    }

    public List<OrderItem> getItems() {
        return items;
    }

    public TrackingId getTrackingId() {
        return trackingId;
    }

    public OrderStatus getOrderStatus() {
        return orderStatus;
    }

    public List<String> getFailureMessages() {
        return Collections.unmodifiableList(failureMessages);
    }

    public OrderPreferences getOrderPreferences() {
        return orderPreferences;
    }

    public static final class Builder {
        private OrderId orderId;
        private CustomerId customerId;
        private RestaurantId restaurantId;
        private StreetAddress deliveryAddress;
        private Money price;
        private List<OrderItem> items;
        private TrackingId trackingId;
        private OrderStatus orderStatus;
        private List<String> failureMessages;
        private OrderPreferences orderPreferences;

        private Builder() {
        }

        public Builder orderId(OrderId val) {
            orderId = val;
            return this;
        }

        public Builder customerId(CustomerId val) {
            customerId = val;
            return this;
        }

        public Builder restaurantId(RestaurantId val) {
            restaurantId = val;
            return this;
        }

        public Builder deliveryAddress(StreetAddress val) {
            deliveryAddress = val;
            return this;
        }

        public Builder price(Money val) {
            price = val;
            return this;
        }

        public Builder items(List<OrderItem> val) {
            items = val;
            return this;
        }

        public Builder trackingId(TrackingId val) {
            trackingId = val;
            return this;
        }

        public Builder orderStatus(OrderStatus val) {
            orderStatus = val;
            return this;
        }

        public Builder failureMessages(List<String> val) {
            failureMessages = val;
            return this;
        }

        public Builder orderPreferences(OrderPreferences val) {
            orderPreferences = val;
            return this;
        }

        public Order build() {
            return new Order(this);
        }
    }
}