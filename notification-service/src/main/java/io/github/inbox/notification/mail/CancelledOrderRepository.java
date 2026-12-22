package io.github.inbox.notification.mail;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;

public interface CancelledOrderRepository extends JpaRepository<CancelledOrderEntity, Long> {

    @Modifying
    @Query(value = """
            INSERT INTO cancelled_orders (order_id, cancelled_at)
            VALUES (:orderId, :cancelledAt)
            ON CONFLICT (order_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("orderId") Long orderId, @Param("cancelledAt") Instant cancelledAt);
}
