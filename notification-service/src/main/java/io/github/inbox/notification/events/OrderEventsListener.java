package io.github.inbox.notification.events;

import io.github.dmitriyiliyov.oncebox.core.OnceboxHeadersUtils;
import io.github.dmitriyiliyov.oncebox.core.inbox.IdempotentConsumer;
import io.github.dmitriyiliyov.oncebox.starter.inbox.NonTransactionalConsumer;
import io.github.inbox.contract.OrderCancelledEvent;
import io.github.inbox.contract.OrderCreatedEvent;
import io.github.inbox.contract.Topics;
import io.github.inbox.notification.logging.ConsumedEventLogContext;
import io.github.inbox.notification.mail.OrderConfirmationMailer;
import net.logstash.logback.marker.Markers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static io.github.inbox.contract.ObservabilityVocabulary.EVENT_ACTION;
import static io.github.inbox.contract.ObservabilityVocabulary.INBOX_EVENT_CONSUMED;
import static io.github.inbox.contract.ObservabilityVocabulary.INBOX_EVENT_FAILED;
import static io.github.inbox.contract.ObservabilityVocabulary.INBOX_EVENT_SKIPPED;

/**
 * Sends an order confirmation for every placed order, at most once per event.
 * <p>
 * An e-mail cannot be taken back, so the inbox records the event before the e-mail is sent: a repeated event is
 * skipped, and so is a redelivery of one whose sending failed - that confirmation is not sent, rather than possibly
 * sent twice. The library logs such a failure with the ids it will not process again.
 * <p>
 * With NonTransactionalConsumer, the event id is committed before the e-mail is sent, so a failed send is not
 * handed to the operation again on redelivery and shows up as inbox.event.skipped on the next delivery.
 */
@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final IdempotentConsumer inbox;
    private final OrderConfirmationMailer mailer;

    public OrderEventsListener(@NonTransactionalConsumer IdempotentConsumer inbox, OrderConfirmationMailer mailer) {
        this.inbox = inbox;
        this.mailer = mailer;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS, containerFactory = "inboxKafkaListenerContainerFactory")
    public void onOrderEvent(List<Message<?>> messages) {
        for (int i = 0; i < messages.size(); i++) {
            Message<?> message = messages.get(i);
            try {
                validate(message);
            } catch (MalformedEventException | UnsupportedEventException e) {
                if (i > 0) {
                    consumeBatchWithLogging(messages.subList(0, i));
                }
                throw new BatchListenerFailedException(e.getMessage(), e, i);
            }
        }
        consumeBatchWithLogging(messages);
    }

    public void onOrderEvents(List<Message<?>> messages) {
        onOrderEvent(messages);
    }

    private void consumeBatchWithLogging(List<Message<?>> messages) {
        Set<UUID> handledIds = new HashSet<>();
        inbox.consume(messages, OrderEventsListener::eventId, received -> handleAll(received, handledIds));
        for (Message<?> message : messages) {
            UUID id = eventId(message);
            if (!handledIds.contains(id)) {
                try (ConsumedEventLogContext ignored = ConsumedEventLogContext.open(message)) {
                    log.info(Markers.append(EVENT_ACTION, INBOX_EVENT_SKIPPED), "Event already consumed, skipped");
                }
            }
        }
    }

    private static void validate(Message<?> message) {
        eventId(message);
        Object payload = message.getPayload();
        if (!(payload instanceof OrderCreatedEvent || payload instanceof OrderCancelledEvent)) {
            throw new UnsupportedEventException(payload);
        }
    }

    private static UUID eventId(Message<?> message) {
        try {
            return OnceboxHeadersUtils.extractId(message);
        } catch (IllegalArgumentException e) {
            throw new MalformedEventException("Message without a usable event id: " + e.getMessage(), e);
        }
    }

    private void handleAll(List<Message<?>> messages, Set<UUID> handledIds) {
        for (Message<?> message : messages) {
            UUID id = eventId(message);
            try (ConsumedEventLogContext ignored = ConsumedEventLogContext.open(message)) {
                try {
                    handle(message);
                } catch (RuntimeException e) {
                    log.warn(Markers.append(EVENT_ACTION, INBOX_EVENT_FAILED), "Event handling failed: {}", e.toString());
                    throw e;
                }
                handledIds.add(id);
                log.info(Markers.append(EVENT_ACTION, INBOX_EVENT_CONSUMED), "Event consumed");
            }
        }
    }

    private void handle(Message<?> message) {
        switch (message.getPayload()) {
            case OrderCreatedEvent created -> mailer.sendConfirmation(eventId(message), created);
            case OrderCancelledEvent cancelled -> log.debug("Order {} cancelled, no e-mail to send", cancelled.orderId());
            default -> throw new UnsupportedEventException(message.getPayload());
        }
    }
}
