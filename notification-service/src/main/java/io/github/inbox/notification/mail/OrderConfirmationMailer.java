package io.github.inbox.notification.mail;

import io.github.inbox.contract.OrderCancelledEvent;
import io.github.inbox.contract.OrderCreatedEvent;
import io.github.inbox.contract.OrderLine;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.mail.MailException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.UUID;

/**
 * Sends the confirmation of a placed order and records that it was sent.
 */
@Component
public class OrderConfirmationMailer {

    private static final Logger log = LoggerFactory.getLogger(OrderConfirmationMailer.class);

    private final JavaMailSender mailSender;
    private final NotificationRepository notifications;
    private final CancelledOrderRepository cancelledOrders;
    private final MailProperties properties;
    private final NotificationMetrics metrics;
    private final Clock clock;

    public OrderConfirmationMailer(JavaMailSender mailSender,
                                   NotificationRepository notifications,
                                   CancelledOrderRepository cancelledOrders,
                                   MailProperties properties,
                                   NotificationMetrics metrics,
                                   Clock clock) {
        this.mailSender = mailSender;
        this.notifications = notifications;
        this.cancelledOrders = cancelledOrders;
        this.properties = properties;
        this.metrics = metrics;
        this.clock = clock;
    }

    @Transactional
    public void recordCancellation(OrderCancelledEvent event) {
        int inserted = cancelledOrders.insertIfAbsent(event.orderId(), clock.instant());
        if (inserted == 0) {
            log.info("Order {} was already recorded as cancelled, ignoring duplicate", event.orderId());
        }
    }

    public void sendConfirmation(UUID eventId, OrderCreatedEvent order) {
        if (notifications.existsByEventId(eventId)) {
            log.info("Confirmation of order {} was already sent for event {}, not sending it again",
                    order.orderId(), eventId);
            return;
        }
        if (cancelledOrders.existsById(order.orderId())) {
            log.info("Order {} was cancelled before confirmation was sent, skipping email for event {}",
                    order.orderId(), eventId);
            return;
        }
        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(properties.from());
        message.setTo(order.customerEmail());
        message.setSubject(subject(order));
        message.setText(body(order));
        Timer.Sample timing = metrics.startSend();
        try {
            mailSender.send(message);
        } catch (MailException e) {
            metrics.sendFailed(timing);
            metrics.failed();
            throw e;
        }
        metrics.sendSucceeded(timing);
        metrics.sent();
        notifications.save(new NotificationEntity(eventId, order.orderId(), order.customerEmail(), message.getSubject(),
                clock.instant()));
    }

    static String subject(OrderCreatedEvent order) {
        return "Your order %d is confirmed".formatted(order.orderId());
    }

    private static String body(OrderCreatedEvent order) {
        StringBuilder text = new StringBuilder("Thank you for your order %d.%n%n".formatted(order.orderId()));
        for (OrderLine line : order.lines()) {
            text.append("%d x %s at %s %s%n".formatted(
                    line.quantity(), line.productId(), line.unitPrice().toPlainString(), order.currency()));
        }
        text.append("%nTotal: %s %s%n".formatted(order.totalAmount().toPlainString(), order.currency()));
        return text.toString();
    }
}
