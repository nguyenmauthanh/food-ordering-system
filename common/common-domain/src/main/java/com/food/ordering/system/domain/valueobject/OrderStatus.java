package com.food.ordering.system.domain.valueobject;

public enum OrderStatus {
    PENDING, PAID, APPROVED, CANCELLING, CANCELLED,
    /**
     * The order was being cancelled after payment (restaurant rejected it), but the payment service could not
     * refund the customer. Terminal state: the customer has been charged for an order that will not be delivered,
     * so it requires manual intervention.
     */
    CANCELLATION_FAILED
}
