package io.github.inbox.notification.events;

import io.github.dmitriyiliyov.oncebox.core.OnceboxHeadersUtils;
import io.github.dmitriyiliyov.oncebox.core.inbox.IdempotentConsumer;
import io.github.dmitriyiliyov.oncebox.starter.inbox.NonTransactionalConsumer;
import io.github.inbox.contract.OrderCancelledEvent;
import io.github.inbox.contract.OrderCreatedEvent;
import io.github.inbox.contract.Topics;
import io.github.inbox.notification.mail.OrderConfirmationMailer;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Sends an order confirmation for every placed order, at most once per event,
 * and records cancellations so a late order-created event does not send an e-mail.
 */
@Component
public class OrderEventsListener {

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
                    inbox.consume(messages.subList(0, i), OrderEventsListener::eventId, this::handleAll);
                }
                throw new BatchListenerFailedException(e.getMessage(), e, i);
            }
        }
        inbox.consume(messages, OrderEventsListener::eventId, this::handleAll);
    }

    public void onOrderEvents(List<Message<?>> messages) {
        onOrderEvent(messages);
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

    private void handleAll(List<Message<?>> messages) {
        for (Message<?> message : messages) {
            handle(message);
        }
    }

    private void handle(Message<?> message) {
        switch (message.getPayload()) {
            case OrderCreatedEvent created -> mailer.sendConfirmation(eventId(message), created);
            case OrderCancelledEvent cancelled -> mailer.recordCancellation(cancelled);
            default -> throw new UnsupportedEventException(message.getPayload());
        }
    }
}
