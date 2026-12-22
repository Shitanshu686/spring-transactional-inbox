package io.github.inbox.notification.mail;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "cancelled_orders")
public class CancelledOrderEntity {

    @Id
    @Column(name = "order_id", nullable = false)
    private Long orderId;

    @Column(name = "cancelled_at", nullable = false)
    private Instant cancelledAt;

    protected CancelledOrderEntity() {
    }

    public CancelledOrderEntity(Long orderId, Instant cancelledAt) {
        this.orderId = orderId;
        this.cancelledAt = cancelledAt;
    }

    public Long getOrderId() {
        return orderId;
    }

    public Instant getCancelledAt() {
        return cancelledAt;
    }
}
