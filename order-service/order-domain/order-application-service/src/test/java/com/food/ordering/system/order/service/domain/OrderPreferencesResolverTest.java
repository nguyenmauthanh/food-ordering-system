package com.food.ordering.system.order.service.domain;

import com.food.ordering.system.domain.valueobject.OrderPreferences;
import com.food.ordering.system.order.service.domain.ports.output.ai.order.noteinterpreter.OrderNoteInterpreter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class OrderPreferencesResolverTest {

    private final OrderNoteInterpreter orderNoteInterpreter = mock(OrderNoteInterpreter.class);
    private final OrderPreferencesResolver resolver = new OrderPreferencesResolver(orderNoteInterpreter);

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   "})
    @DisplayName("resolve: returns empty preferences without calling the AI for missing notes")
    void shouldSkipInterpreterForBlankNotes(String orderNotes) {
        assertEquals(OrderPreferences.builder().build(), resolver.resolve(orderNotes));
        verifyNoInteractions(orderNoteInterpreter);
    }

    @Test
    @DisplayName("resolve: returns interpreted preferences")
    void shouldReturnInterpretedPreferences() {
        OrderPreferences interpreted = OrderPreferences.builder().removeIngredients(List.of("onion")).build();
        when(orderNoteInterpreter.interpret("no onion")).thenReturn(interpreted);

        assertEquals(interpreted, resolver.resolve("no onion"));
    }

    @Test
    @DisplayName("resolve: falls back to empty preferences when the AI fails or returns nothing")
    void shouldFallBackToEmptyPreferences() {
        when(orderNoteInterpreter.interpret("boom")).thenThrow(new IllegalStateException("timeout"));
        when(orderNoteInterpreter.interpret("null")).thenReturn(null);

        assertEquals(OrderPreferences.builder().build(), resolver.resolve("boom"));
        assertEquals(OrderPreferences.builder().build(), resolver.resolve("null"));
    }

    @Test
    @DisplayName("resolve: is declared to refuse running inside a transaction")
    void shouldRefuseToRunInsideTransaction() throws NoSuchMethodException {
        Transactional transactional = OrderPreferencesResolver.class
                .getMethod("resolve", String.class)
                .getAnnotation(Transactional.class);

        assertEquals(Propagation.NEVER, transactional.propagation());
    }
}
