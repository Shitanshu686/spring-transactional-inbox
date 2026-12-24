package io.github.inbox.notification.events;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.dmitriyiliyov.oncebox.core.inbox.EventIdExtractor;
import io.github.dmitriyiliyov.oncebox.core.inbox.IdempotentConsumer;
import io.github.inbox.contract.ObservabilityVocabulary;
import io.github.inbox.contract.OrderCancelledEvent;
import io.github.inbox.contract.OrderCreatedEvent;
import io.github.inbox.contract.OrderLine;
import io.github.inbox.notification.mail.OrderConfirmationMailer;
import io.github.inbox.notification.support.CapturedLogs;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.MDC;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class OrderEventsListenerUnitTest {

    private static final UUID EVENT_ID_1 = UUID.fromString("0195f0a0-0000-7000-8000-000000000001");
    private static final UUID EVENT_ID_2 = UUID.fromString("0195f0a0-0000-7000-8000-000000000002");
    private static final UUID EVENT_ID_3 = UUID.fromString("0195f0a0-0000-7000-8000-000000000003");
    private static final Instant NOW = Instant.parse("2026-11-14T10:00:00Z");

    @Mock
    private OrderConfirmationMailer mailer;

    private PassThroughIdempotentConsumer inbox;
    private OrderEventsListener tested;

    @BeforeEach
    void setUp() {
        MDC.clear();
        inbox = new PassThroughIdempotentConsumer();
        tested = new OrderEventsListener(inbox, mailer);
    }

    @Test
    @DisplayName("UT onOrderEvent() when a mixed batch arrives should send confirmations for created and skip cancelled")
    void onOrderEvent_whenMixedBatchArrives_shouldSendConfirmationsForCreatedAndSkipCancelled() {
        OrderCreatedEvent created1 = new OrderCreatedEvent(7L, 42L, "jane.doe@example.com",
                List.of(new OrderLine("sku-1", 1, BigDecimal.TEN)), BigDecimal.TEN, "EUR", NOW);
        OrderCancelledEvent cancelled = new OrderCancelledEvent(8L, 43L, null, NOW);
        OrderCreatedEvent created2 = new OrderCreatedEvent(9L, 44L, "john.doe@example.com",
                List.of(new OrderLine("sku-2", 2, BigDecimal.TWO)), BigDecimal.TWO, "EUR", NOW);

        List<Message<?>> batch = List.of(
                message(EVENT_ID_1, created1),
                message(EVENT_ID_2, cancelled),
                message(EVENT_ID_3, created2)
        );

        try (CapturedLogs logs = CapturedLogs.of(OrderEventsListener.class)) {
            tested.onOrderEvent(batch);

            verify(mailer).sendConfirmation(EVENT_ID_1, created1);
            verify(mailer).sendConfirmation(EVENT_ID_3, created2);
            verifyNoMoreInteractions(mailer);
            assertThat(inbox.consumedIds()).containsExactly(EVENT_ID_1, EVENT_ID_2, EVENT_ID_3);
            List<JsonNode> actionLines = logs.lines().stream()
                    .filter(node -> node.has(ObservabilityVocabulary.EVENT_ACTION))
                    .toList();
            assertThat(actionLines).hasSize(3);
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }
    }

    @Test
    @DisplayName("UT onOrderEvent() when duplicate event id appears in same batch should log consumed for first and skipped for second with offsets")
    void onOrderEvent_whenDuplicateEventIdInSameBatch_shouldLogConsumedAndSkippedWithOffsets() {
        OrderCreatedEvent created = new OrderCreatedEvent(7L, 42L, "jane.doe@example.com",
                List.of(new OrderLine("sku-1", 1, BigDecimal.TEN)), BigDecimal.TEN, "EUR", NOW);

        IdempotentConsumer deduplicatingInbox = new IdempotentConsumer() {
            @Override
            public void consume(UUID eventId, Runnable operation) {
                operation.run();
            }

            @Override
            public <T> void consume(T message, EventIdExtractor<T> idExtractor, Consumer<T> operation) {
                operation.accept(message);
            }

            @Override
            public void consume(Set<UUID> ids, Consumer<Set<UUID>> operation) {
                operation.accept(ids);
            }

            @Override
            public <T> void consume(List<T> messages, EventIdExtractor<T> idExtractor, Consumer<List<T>> operation) {
                Set<UUID> seen = new HashSet<>();
                List<T> firstOccurrences = new ArrayList<>();
                for (T msg : messages) {
                    if (seen.add(idExtractor.extract(msg))) {
                        firstOccurrences.add(msg);
                    }
                }
                operation.accept(firstOccurrences);
            }
        };
        OrderEventsListener listener = new OrderEventsListener(deduplicatingInbox, mailer);

        List<Message<?>> batch = List.of(
                messageWithOffset(EVENT_ID_1, created, 11L),
                messageWithOffset(EVENT_ID_1, created, 12L)
        );

        try (CapturedLogs logs = CapturedLogs.of(OrderEventsListener.class)) {
            listener.onOrderEvent(batch);

            verify(mailer).sendConfirmation(EVENT_ID_1, created);
            verifyNoMoreInteractions(mailer);

            List<JsonNode> actionLines = logs.lines().stream()
                    .filter(node -> node.has(ObservabilityVocabulary.EVENT_ACTION))
                    .toList();
            assertThat(actionLines).hasSize(2);
            assertThat(actionLines.get(0).path(ObservabilityVocabulary.EVENT_ACTION).asText())
                    .isEqualTo(ObservabilityVocabulary.INBOX_EVENT_CONSUMED);
            assertThat(actionLines.get(0).path(ObservabilityVocabulary.KAFKA_OFFSET).asText()).isEqualTo("11");
            assertThat(actionLines.get(1).path(ObservabilityVocabulary.EVENT_ACTION).asText())
                    .isEqualTo(ObservabilityVocabulary.INBOX_EVENT_SKIPPED);
            assertThat(actionLines.get(1).path(ObservabilityVocabulary.KAFKA_OFFSET).asText()).isEqualTo("12");
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }
    }

    @Test
    @DisplayName("UT onOrderEvent() when mailer fails should log inbox.event.failed and clean MDC")
    void onOrderEvent_whenMailerFails_shouldLogFailedAndCleanMdc() {
        OrderCreatedEvent created = new OrderCreatedEvent(7L, 42L, "jane.doe@example.com",
                List.of(new OrderLine("sku-1", 1, BigDecimal.TEN)), BigDecimal.TEN, "EUR", NOW);
        doThrow(new RuntimeException("smtp down")).when(mailer).sendConfirmation(any(), any());

        try (CapturedLogs logs = CapturedLogs.of(OrderEventsListener.class)) {
            assertThatThrownBy(() -> tested.onOrderEvent(List.of(message(EVENT_ID_1, created))))
                    .isInstanceOf(RuntimeException.class);

            assertThat(logs.lines())
                    .anyMatch(node -> ObservabilityVocabulary.INBOX_EVENT_FAILED
                            .equals(node.path(ObservabilityVocabulary.EVENT_ACTION).asText()));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }
    }

    @Test
    @DisplayName("UT onOrderEvent() when a record has an invalid event id header at index 2 should fail the batch at index 2")
    void onOrderEvent_whenEventIdIsNotUuidAtIndex2_shouldFailBatchAtIndex2() {
        OrderCreatedEvent created1 = new OrderCreatedEvent(7L, 42L, "jane.doe@example.com",
                List.of(new OrderLine("sku-1", 1, BigDecimal.TEN)), BigDecimal.TEN, "EUR", NOW);
        OrderCancelledEvent cancelled = new OrderCancelledEvent(8L, 43L, null, NOW);
        Message<?> badId = MessageBuilder.withPayload("{}").setHeader("oncebox_event_id", "not-a-uuid").build();

        List<Message<?>> batch = List.of(
                message(EVENT_ID_1, created1),
                message(EVENT_ID_2, cancelled),
                badId
        );

        assertThatThrownBy(() -> tested.onOrderEvent(batch))
                .isInstanceOf(BatchListenerFailedException.class)
                .hasCauseInstanceOf(MalformedEventException.class)
                .satisfies(ex -> assertThat(((BatchListenerFailedException) ex).getIndex()).isEqualTo(2));

        verify(mailer).sendConfirmation(EVENT_ID_1, created1);
        assertThat(inbox.consumedIds()).containsExactly(EVENT_ID_1, EVENT_ID_2);
    }

    @Test
    @DisplayName("UT onOrderEvent() when a record is missing an event id header at index 2 should fail the batch at index 2")
    void onOrderEvent_whenEventIdHeaderIsMissingAtIndex2_shouldFailBatchAtIndex2() {
        OrderCreatedEvent created1 = new OrderCreatedEvent(7L, 42L, "jane.doe@example.com",
                List.of(new OrderLine("sku-1", 1, BigDecimal.TEN)), BigDecimal.TEN, "EUR", NOW);
        OrderCancelledEvent cancelled = new OrderCancelledEvent(8L, 43L, null, NOW);
        Message<?> missingId = MessageBuilder.withPayload("{}").build();

        List<Message<?>> batch = List.of(
                message(EVENT_ID_1, created1),
                message(EVENT_ID_2, cancelled),
                missingId
        );

        assertThatThrownBy(() -> tested.onOrderEvent(batch))
                .isInstanceOf(BatchListenerFailedException.class)
                .hasCauseInstanceOf(MalformedEventException.class)
                .satisfies(ex -> assertThat(((BatchListenerFailedException) ex).getIndex()).isEqualTo(2));

        verify(mailer).sendConfirmation(EVENT_ID_1, created1);
        assertThat(inbox.consumedIds()).containsExactly(EVENT_ID_1, EVENT_ID_2);
    }

    @Test
    @DisplayName("UT onOrderEvent() when a record has an unknown payload should fail the batch with unsupported event cause")
    void onOrderEvent_whenPayloadIsUnknown_shouldFailBatchWithUnsupportedEventCause() {
        Message<?> unknown = message(EVENT_ID_1, "something else");

        assertThatThrownBy(() -> tested.onOrderEvent(List.of(unknown)))
                .isInstanceOf(BatchListenerFailedException.class)
                .hasCauseInstanceOf(UnsupportedEventException.class)
                .satisfies(ex -> assertThat(((BatchListenerFailedException) ex).getIndex()).isZero());

        verifyNoInteractions(mailer);
        assertThat(inbox.consumedIds()).isEmpty();
    }

    @Test
    @DisplayName("UT onOrderEvents() when batch arrives should delegate to onOrderEvent")
    void onOrderEvents_whenBatchArrives_shouldDelegateToOnOrderEvent() {
        OrderCreatedEvent created = new OrderCreatedEvent(7L, 42L, "jane.doe@example.com",
                List.of(new OrderLine("sku-1", 1, BigDecimal.TEN)), BigDecimal.TEN, "EUR", NOW);
        List<Message<?>> batch = List.of(message(EVENT_ID_1, created));

        tested.onOrderEvents(batch);

        verify(mailer).sendConfirmation(EVENT_ID_1, created);
        assertThat(inbox.consumedIds()).containsExactly(EVENT_ID_1);
    }

    private static Message<?> message(UUID eventId, Object payload) {
        return MessageBuilder.withPayload(payload)
                .setHeader("oncebox_event_id", eventId.toString())
                .build();
    }

    private static Message<?> messageWithOffset(UUID eventId, Object payload, long offset) {
        return MessageBuilder.withPayload(payload)
                .setHeader("oncebox_event_id", eventId.toString())
                .setHeader(KafkaHeaders.OFFSET, offset)
                .build();
    }
}
