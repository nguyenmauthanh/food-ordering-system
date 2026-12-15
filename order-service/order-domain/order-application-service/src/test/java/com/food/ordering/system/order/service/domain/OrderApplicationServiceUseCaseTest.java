package com.food.ordering.system.order.service.domain;

import com.food.ordering.system.domain.outbox.OutboxStatus;
import com.food.ordering.system.domain.saga.SagaStatus;
import com.food.ordering.system.domain.valueobject.*;
import com.food.ordering.system.order.service.domain.dto.create.CreateOrderCommand;
import com.food.ordering.system.order.service.domain.dto.create.CreateOrderResponse;
import com.food.ordering.system.order.service.domain.dto.create.OrderAddress;
import com.food.ordering.system.order.service.domain.dto.create.OrderItem;
import com.food.ordering.system.order.service.domain.dto.track.TrackOrderQuery;
import com.food.ordering.system.order.service.domain.dto.track.TrackOrderResponse;
import com.food.ordering.system.order.service.domain.entity.Customer;
import com.food.ordering.system.order.service.domain.entity.Order;
import com.food.ordering.system.order.service.domain.entity.Product;
import com.food.ordering.system.order.service.domain.entity.Restaurant;
import com.food.ordering.system.order.service.domain.exception.OrderDomainException;
import com.food.ordering.system.order.service.domain.exception.OrderNotFoundException;
import com.food.ordering.system.order.service.domain.mapper.OrderDataMapper;
import com.food.ordering.system.order.service.domain.outbox.model.payment.OrderPaymentOutboxMessage;
import com.food.ordering.system.order.service.domain.outbox.model.payment.OrderPaymentOutboxPayload;
import com.food.ordering.system.order.service.domain.ports.input.service.OrderApplicationService;
import com.food.ordering.system.order.service.domain.ports.output.ai.order.noteinterpreter.OrderNoteInterpreter;
import com.food.ordering.system.order.service.domain.ports.output.repository.CustomerRepository;
import com.food.ordering.system.order.service.domain.ports.output.repository.OrderRepository;
import com.food.ordering.system.order.service.domain.ports.output.repository.PaymentOutboxRepository;
import com.food.ordering.system.order.service.domain.ports.output.repository.RestaurantRepository;
import com.food.ordering.system.order.service.domain.valueobject.TrackingId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.food.ordering.system.domain.DomainConstants.UTC;
import static com.food.ordering.system.domain.saga.SagaConstants.ORDER_SAGA_NAME;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@SpringBootTest(classes = OrderTestConfiguration.class)
class OrderApplicationServiceUseCaseTest {

    private static final UUID CUSTOMER_ID = UUID.fromString("d215b5f8-0249-4dc5-89a3-51fd148cfb41");
    private static final UUID RESTAURANT_ID = UUID.fromString("d215b5f8-0249-4dc5-89a3-51fd148cfb45");
    private static final UUID ORDER_ID = UUID.fromString("15a497c1-0f4b-4eff-b9f4-c402c8c07afb");
    private static final UUID TRACKING_ID = UUID.fromString("25a497c1-0f4b-4eff-b9f4-c402c8c07afc");
    private static final UUID PRODUCT_ID_1 = UUID.fromString("d215b5f8-0249-4dc5-89a3-51fd148cfb48");
    private static final UUID PRODUCT_ID_2 = UUID.fromString("d215b5f8-0249-4dc5-89a3-51fd148cfb49");
    private static final UUID SAGA_ID = UUID.fromString("15a497c1-0f4b-4eff-b9f4-c402c8c07afa");
    private static final BigDecimal PRICE = new BigDecimal("200.00");
    private static final String ORDER_NOTES = "no onions pls, with pickles, extra spicy but not too spicy. Leave at the door!";

    @Autowired
    private OrderApplicationService orderApplicationService;
    @Autowired
    private OrderDataMapper orderDataMapper;
    @Autowired
    private OrderRepository orderRepository;
    @Autowired
    private CustomerRepository customerRepository;
    @Autowired
    private RestaurantRepository restaurantRepository;
    @Autowired
    private OrderNoteInterpreter orderNoteInterpreter;
    @Autowired
    private PaymentOutboxRepository paymentOutboxRepository;

    private CreateOrderCommand createOrderCommand;
    private CreateOrderCommand createOrderCommandWrongPrice;
    private CreateOrderCommand createOrderCommandWrongProductPrice;
    private OrderPreferences interpretedPreferences;

    @BeforeEach
    void setUp() {
        reset(orderRepository, customerRepository, restaurantRepository, orderNoteInterpreter, paymentOutboxRepository);

        createOrderCommand = CreateOrderCommand.builder()
                .customerId(CUSTOMER_ID)
                .restaurantId(RESTAURANT_ID)
                .address(OrderAddress.builder()
                        .street("street_1")
                        .postalCode("1000AB")
                        .city("Paris")
                        .build())
                .price(PRICE)
                .items(List.of(
                        OrderItem.builder()
                                .productId(PRODUCT_ID_1)
                                .quantity(1)
                                .price(new BigDecimal("50.00"))
                                .subTotal(new BigDecimal("50.00"))
                                .build(),
                        OrderItem.builder()
                                .productId(PRODUCT_ID_2)
                                .quantity(3)
                                .price(new BigDecimal("50.00"))
                                .subTotal(new BigDecimal("150.00"))
                                .build()))
                .orderNotes(ORDER_NOTES)
                .build();

        createOrderCommandWrongPrice = CreateOrderCommand.builder()
                .customerId(CUSTOMER_ID)
                .restaurantId(RESTAURANT_ID)
                .address(OrderAddress.builder()
                        .street("street_1")
                        .postalCode("1000AB")
                        .city("Paris")
                        .build())
                .price(new BigDecimal("250.00"))
                .items(List.of(
                        OrderItem.builder()
                                .productId(PRODUCT_ID_1)
                                .quantity(1)
                                .price(new BigDecimal("50.00"))
                                .subTotal(new BigDecimal("50.00"))
                                .build(),
                        OrderItem.builder()
                                .productId(PRODUCT_ID_2)
                                .quantity(3)
                                .price(new BigDecimal("50.00"))
                                .subTotal(new BigDecimal("150.00"))
                                .build()))
                .build();

        createOrderCommandWrongProductPrice = CreateOrderCommand.builder()
                .customerId(CUSTOMER_ID)
                .restaurantId(RESTAURANT_ID)
                .address(OrderAddress.builder()
                        .street("street_1")
                        .postalCode("1000AB")
                        .city("Paris")
                        .build())
                .price(new BigDecimal("210.00"))
                .items(List.of(
                        OrderItem.builder()
                                .productId(PRODUCT_ID_1)
                                .quantity(1)
                                .price(new BigDecimal("60.00"))
                                .subTotal(new BigDecimal("50.00"))
                                .build(),
                        OrderItem.builder()
                                .productId(PRODUCT_ID_2)
                                .quantity(3)
                                .price(new BigDecimal("50.00"))
                                .subTotal(new BigDecimal("150.00"))
                                .build()))
                .build();

        Customer customer = new Customer(new CustomerId(CUSTOMER_ID));
        Restaurant activeRestaurant = buildRestaurant(true);

        interpretedPreferences = OrderPreferences.builder()
                .addIngredients(List.of("pickle"))
                .removeIngredients(List.of("onion"))
                .spiceLevel(SpiceLevel.MEDIUM)
                .deliveryInstructions("Leave at the door!")
                .build();

        Order savedOrder = orderDataMapper.createOrderCommandToOrder(createOrderCommand);
        savedOrder.setId(new OrderId(ORDER_ID));
        savedOrder.updateOrderPreferences(interpretedPreferences);

        when(customerRepository.findCustomer(CUSTOMER_ID)).thenReturn(Optional.of(customer));
        when(restaurantRepository.findRestaurantInformation(
                orderDataMapper.createOrderCommandToRestaurant(createOrderCommand)))
                .thenReturn(Optional.of(activeRestaurant));
        when(orderRepository.save(any(Order.class))).thenReturn(savedOrder);
        when(paymentOutboxRepository.save(any(OrderPaymentOutboxMessage.class)))
                .thenReturn(buildOrderPaymentOutboxMessage());
        when(orderNoteInterpreter.interpret(ORDER_NOTES)).thenReturn(interpretedPreferences);
    }

    @Test
    @DisplayName("createOrder: persists PENDING order with interpreted preferences and STARTED payment outbox message")
    void shouldCreateOrderAndSaveInitialPaymentOutboxMessage() {
        CreateOrderResponse response = orderApplicationService.createOrder(createOrderCommand);

        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        ArgumentCaptor<OrderPaymentOutboxMessage> outboxCaptor = ArgumentCaptor.forClass(OrderPaymentOutboxMessage.class);

        verify(orderNoteInterpreter).interpret(ORDER_NOTES);
        verify(orderRepository).save(orderCaptor.capture());
        verify(paymentOutboxRepository).save(outboxCaptor.capture());

        Order persistedOrder = orderCaptor.getValue();
        OrderPaymentOutboxMessage savedOutbox = outboxCaptor.getValue();

        assertAll("CreateOrder response, persisted aggregate and initial outbox message",
                () -> assertEquals(OrderStatus.PENDING, response.getOrderStatus()),
                () -> assertEquals("Order created successfully", response.getMessage()),
                () -> assertNotNull(response.getOrderTrackingId()),
                () -> assertEquals(OrderStatus.PENDING, persistedOrder.getOrderStatus()),
                () -> assertEquals(interpretedPreferences, persistedOrder.getOrderPreferences()),
                () -> assertEquals(ORDER_SAGA_NAME, savedOutbox.getType()),
                () -> assertEquals(OrderStatus.PENDING, savedOutbox.getOrderStatus()),
                () -> assertEquals(SagaStatus.STARTED, savedOutbox.getSagaStatus()),
                () -> assertEquals(OutboxStatus.STARTED, savedOutbox.getOutboxStatus()),
                () -> assertEquals(PaymentOrderStatus.PENDING, savedOutbox.getPayload().paymentOrderStatus())
        );
    }

    @Test
    @DisplayName("createOrder: calls the AI interpreter outside any transaction, then persists order and outbox inside one")
    void shouldInterpretOrderNotesOutsideTransactionAndPersistInsideTransaction() {
        List<Boolean> transactionActiveDuringInterpretation = new java.util.ArrayList<>();
        List<Boolean> transactionActiveDuringOrderSave = new java.util.ArrayList<>();
        List<Boolean> transactionActiveDuringOutboxSave = new java.util.ArrayList<>();
        Order savedOrder = orderDataMapper.createOrderCommandToOrder(createOrderCommand);
        savedOrder.setId(new OrderId(ORDER_ID));

        when(orderNoteInterpreter.interpret(ORDER_NOTES)).thenAnswer(invocation -> {
            transactionActiveDuringInterpretation.add(TransactionSynchronizationManager.isActualTransactionActive());
            return interpretedPreferences;
        });
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> {
            transactionActiveDuringOrderSave.add(TransactionSynchronizationManager.isActualTransactionActive());
            return savedOrder;
        });
        when(paymentOutboxRepository.save(any(OrderPaymentOutboxMessage.class))).thenAnswer(invocation -> {
            transactionActiveDuringOutboxSave.add(TransactionSynchronizationManager.isActualTransactionActive());
            return buildOrderPaymentOutboxMessage();
        });

        orderApplicationService.createOrder(createOrderCommand);

        assertAll("AI call must not hold a DB transaction; order and outbox must share one",
                () -> assertEquals(List.of(false), transactionActiveDuringInterpretation),
                () -> assertEquals(List.of(true), transactionActiveDuringOrderSave),
                () -> assertEquals(List.of(true), transactionActiveDuringOutboxSave));
    }

    @Test
    @DisplayName("createOrder: still creates the order with empty preferences when the AI interpreter fails")
    void shouldCreateOrderWithEmptyPreferencesWhenInterpreterFails() {
        when(orderNoteInterpreter.interpret(ORDER_NOTES)).thenThrow(new IllegalStateException("model unavailable"));

        CreateOrderResponse response = orderApplicationService.createOrder(createOrderCommand);

        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderRepository).save(orderCaptor.capture());
        assertAll(
                () -> assertEquals(OrderStatus.PENDING, response.getOrderStatus()),
                () -> assertEquals(OrderPreferences.builder().build(), orderCaptor.getValue().getOrderPreferences()));
    }

    @Test
    @DisplayName("createOrder: throws OrderDomainException when total price does not match sum of item subtotals")
    void shouldThrowExceptionWhenTotalPriceIsWrong() {
        OrderDomainException exception = assertThrows(OrderDomainException.class,
                () -> orderApplicationService.createOrder(createOrderCommandWrongPrice));

        assertEquals("Total price: 250.00 is not equal to Order items total: 200.00!", exception.getMessage());
        verifyNoInteractions(orderRepository, paymentOutboxRepository);
    }

    @Test
    @DisplayName("createOrder: throws OrderDomainException when item price does not match restaurant product price")
    void shouldThrowExceptionWhenProductPriceIsWrong() {
        OrderDomainException exception = assertThrows(OrderDomainException.class,
                () -> orderApplicationService.createOrder(createOrderCommandWrongProductPrice));

        assertEquals("Order item price: 60.00 is not valid for product: d215b5f8-0249-4dc5-89a3-51fd148cfb48",
                exception.getMessage());
        verifyNoInteractions(orderRepository, paymentOutboxRepository);
    }

    @Test
    @DisplayName("createOrder: throws OrderDomainException when restaurant is not active")
    void shouldThrowExceptionWhenRestaurantIsInactive() {
        when(restaurantRepository.findRestaurantInformation(
                orderDataMapper.createOrderCommandToRestaurant(createOrderCommand)))
                .thenReturn(Optional.of(buildRestaurant(false)));

        OrderDomainException exception = assertThrows(OrderDomainException.class,
                () -> orderApplicationService.createOrder(createOrderCommand));

        assertEquals("Restaurant with id: d215b5f8-0249-4dc5-89a3-51fd148cfb45 is currently not active",
                exception.getMessage());
        verifyNoInteractions(orderRepository, paymentOutboxRepository);
    }

    @Test
    @DisplayName("createOrder: throws OrderDomainException when customer does not exist")
    void shouldThrowExceptionWhenCustomerIsNotFound() {
        when(customerRepository.findCustomer(CUSTOMER_ID)).thenReturn(Optional.empty());

        OrderDomainException exception = assertThrows(OrderDomainException.class,
                () -> orderApplicationService.createOrder(createOrderCommand));

        assertTrue(exception.getMessage().contains(CUSTOMER_ID.toString()));
        verifyNoInteractions(restaurantRepository, orderRepository, paymentOutboxRepository);
    }

    @Test
    @DisplayName("createOrder: throws OrderDomainException when restaurant does not exist")
    void shouldThrowExceptionWhenRestaurantIsNotFound() {
        when(restaurantRepository.findRestaurantInformation(
                orderDataMapper.createOrderCommandToRestaurant(createOrderCommand)))
                .thenReturn(Optional.empty());

        OrderDomainException exception = assertThrows(OrderDomainException.class,
                () -> orderApplicationService.createOrder(createOrderCommand));

        assertTrue(exception.getMessage().contains(RESTAURANT_ID.toString()));
        verifyNoInteractions(orderRepository, paymentOutboxRepository);
    }

    @Test
    @DisplayName("trackOrder: returns order status and failure messages when tracking id exists")
    void shouldReturnTrackOrderResponseWhenOrderExists() {
        Order trackedOrder = orderDataMapper.createOrderCommandToOrder(createOrderCommand);
        trackedOrder.initializeOrder();
        trackedOrder.pay();
        trackedOrder.approve();
        UUID generatedTrackingId = trackedOrder.getTrackingId().getValue();

        when(orderRepository.findByTrackingId(new TrackingId(generatedTrackingId)))
                .thenReturn(Optional.of(trackedOrder));

        TrackOrderResponse response = orderApplicationService.trackOrder(
                TrackOrderQuery.builder().orderTrackingId(generatedTrackingId).build());

        assertAll("TrackOrder response",
                () -> assertEquals(generatedTrackingId, response.getOrderTrackingId()),
                () -> assertEquals(OrderStatus.APPROVED, response.getOrderStatus()),
                () -> assertTrue(response.getFailureMessages().isEmpty())
        );
    }

    @Test
    @DisplayName("trackOrder: throws OrderNotFoundException when tracking id does not exist")
    void shouldThrowOrderNotFoundExceptionWhenTrackingIdDoesNotExist() {
        when(orderRepository.findByTrackingId(new TrackingId(TRACKING_ID)))
                .thenReturn(Optional.empty());

        TrackOrderQuery query = TrackOrderQuery.builder().orderTrackingId(TRACKING_ID).build();

        OrderNotFoundException exception = assertThrows(OrderNotFoundException.class,
                () -> orderApplicationService.trackOrder(query));

        assertTrue(exception.getMessage().contains(TRACKING_ID.toString()));
    }

    private static Restaurant buildRestaurant(boolean active) {
        return Restaurant.builder()
                .restaurantId(new RestaurantId(RESTAURANT_ID))
                .products(List.of(
                        new Product(new ProductId(PRODUCT_ID_1), "product-1", new Money(new BigDecimal("50.00"))),
                        new Product(new ProductId(PRODUCT_ID_2), "product-2", new Money(new BigDecimal("50.00")))))
                .active(active)
                .build();
    }

    private static OrderPaymentOutboxMessage buildOrderPaymentOutboxMessage() {
        OrderPaymentOutboxPayload paymentPayload = new OrderPaymentOutboxPayload(
                new OrderId(ORDER_ID),
                new CustomerId(CUSTOMER_ID),
                new Money(PRICE),
                ZonedDateTime.now(ZoneId.of(UTC)),
                PaymentOrderStatus.PENDING
        );

        return OrderPaymentOutboxMessage.builder()
                .id(UUID.randomUUID())
                .sagaId(SAGA_ID)
                .createdAt(ZonedDateTime.now(ZoneId.of(UTC)))
                .type(ORDER_SAGA_NAME)
                .payload(paymentPayload)
                .orderStatus(OrderStatus.PENDING)
                .sagaStatus(SagaStatus.STARTED)
                .outboxStatus(OutboxStatus.STARTED)
                .version(0)
                .build();
    }
}