package com.food.ordering.system.order.service.domain;

import com.food.ordering.system.domain.valueobject.OrderPreferences;
import com.food.ordering.system.order.service.domain.dto.create.CreateOrderCommand;
import com.food.ordering.system.order.service.domain.dto.create.CreateOrderResponse;
import com.food.ordering.system.order.service.domain.dto.track.TrackOrderQuery;
import com.food.ordering.system.order.service.domain.dto.track.TrackOrderResponse;
import com.food.ordering.system.order.service.domain.ports.input.service.OrderApplicationService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.validation.annotation.Validated;

@Slf4j
@Validated
@Service
class OrderApplicationServiceUseCase implements OrderApplicationService {
    private final OrderPreferencesResolver orderPreferencesResolver;
    private final OrderCreateCommandHandler orderCreateCommandHandler;
    private final OrderTrackCommandHandler orderTrackCommandHandler;

    public OrderApplicationServiceUseCase(OrderPreferencesResolver orderPreferencesResolver,
                                          OrderCreateCommandHandler orderCreateCommandHandler,
                                          OrderTrackCommandHandler orderTrackCommandHandler) {
        this.orderPreferencesResolver = orderPreferencesResolver;
        this.orderCreateCommandHandler = orderCreateCommandHandler;
        this.orderTrackCommandHandler = orderTrackCommandHandler;
    }

    @Override
    public CreateOrderResponse createOrder(CreateOrderCommand createOrderCommand) {
        // The slow, remote AI call runs first and outside any transaction. Only then is the short DB transaction
        // opened that atomically persists the order together with its payment outbox message.
        OrderPreferences orderPreferences = orderPreferencesResolver.resolve(createOrderCommand.getOrderNotes());
        return orderCreateCommandHandler.createOrder(createOrderCommand, orderPreferences);
    }

    @Override
    public TrackOrderResponse trackOrder(TrackOrderQuery trackOrderQuery) {
        return orderTrackCommandHandler.trackOrder(trackOrderQuery);
    }
}
