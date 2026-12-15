package com.food.ordering.system.order.service.domain;

import com.food.ordering.system.domain.valueobject.OrderPreferences;
import com.food.ordering.system.order.service.domain.ports.output.ai.order.noteinterpreter.OrderNoteInterpreter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Turns free-text order notes into structured {@link OrderPreferences}.
 * <p>
 * The interpreter calls an external LLM, which may take seconds and is retried. It must therefore never run
 * inside a database transaction: holding a JDBC connection while waiting on a remote model exhausts the
 * connection pool under load. {@link Propagation#NEVER} makes Spring fail fast if a caller ever wraps this
 * call in a transaction again.
 * <p>
 * AI interpretation is best effort: any failure yields empty preferences so that order creation never depends
 * on the availability of the model.
 */
@Slf4j
@Component
public class OrderPreferencesResolver {

    private final OrderNoteInterpreter orderNoteInterpreter;

    public OrderPreferencesResolver(OrderNoteInterpreter orderNoteInterpreter) {
        this.orderNoteInterpreter = orderNoteInterpreter;
    }

    @Transactional(propagation = Propagation.NEVER)
    public OrderPreferences resolve(String orderNotes) {
        if (orderNotes == null || orderNotes.isBlank()) {
            return emptyPreferences();
        }
        try {
            OrderPreferences orderPreferences = orderNoteInterpreter.interpret(orderNotes);
            return orderPreferences != null ? orderPreferences : emptyPreferences();
        } catch (RuntimeException e) {
            log.warn("AI order note interpreter failed, continuing without order preferences: {}", e.getMessage());
            return emptyPreferences();
        }
    }

    private static OrderPreferences emptyPreferences() {
        return OrderPreferences.builder().build();
    }
}
