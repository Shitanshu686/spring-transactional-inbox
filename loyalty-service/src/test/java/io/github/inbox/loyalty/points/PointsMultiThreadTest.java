package io.github.inbox.loyalty.points;

import io.github.dmitriyiliyov.oncebox.core.inbox.IdempotentConsumer;
import io.github.dmitriyiliyov.oncebox.starter.inbox.TransactionalConsumer;
import io.github.inbox.contract.OrderCreatedEvent;
import io.github.inbox.contract.OrderLine;
import io.github.inbox.loyalty.support.ApplicationIntegrationTest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
@TestPropertySource(properties = {
        "spring.kafka.listener.auto-startup=false",
        "spring.datasource.hikari.maximum-pool-size=12"
})
class PointsMultiThreadTest extends ApplicationIntegrationTest {

    private static final int THREADS = 8;
    private static final Instant NOW = Instant.parse("2026-11-14T10:00:00Z");

    private final IdempotentConsumer inbox;
    private final PointsService points;
    private final LedgerEntryRepository ledger;
    private final CustomerPointsRepository balances;
    private final JdbcTemplate jdbc;

    PointsMultiThreadTest(@TransactionalConsumer IdempotentConsumer inbox,
                          PointsService points,
                          LedgerEntryRepository ledger,
                          CustomerPointsRepository balances,
                          JdbcTemplate jdbc) {
        this.inbox = inbox;
        this.points = points;
        this.ledger = ledger;
        this.balances = balances;
        this.jdbc = jdbc;
    }

    @RepeatedTest(20)
    @DisplayName("MT consume() when same event arrives concurrently on N threads should accrue points once")
    void consume_whenSameEventDeliveredConcurrently_shouldAccrueOnce() throws Exception {
        UUID eventId = UUID.randomUUID();
        long orderId = 100_000L + Math.abs(eventId.getMostSignificantBits() % 90_000L);
        long customerId = 50_000L + Math.abs(eventId.getLeastSignificantBits() % 90_000L);
        OrderCreatedEvent event = order(orderId, customerId, new BigDecimal("100.00"));

        AtomicInteger executions = new AtomicInteger();
        List<Throwable> failures = runBurst(THREADS, () -> {
            inbox.consume(eventId, () -> {
                executions.incrementAndGet();
                points.accrue(event);
            });
            return null;
        });

        assertThat(failures).allSatisfy(ex -> assertThat(ex)
                .isInstanceOfAny(OptimisticLockingFailureException.class, DataIntegrityViolationException.class));
        assertThat(executions.get()).isLessThanOrEqualTo(THREADS);
        assertThat(ledger.findByOrderIdAndKind(orderId, LedgerEntryKind.ACCRUAL)).isPresent();
        assertThat(balances.findById(customerId)).hasValueSatisfying(
                balance -> assertThat(balance.getBalance()).isEqualTo(100L));
        assertInboxRecordedOnce(eventId);
    }

    @RepeatedTest(20)
    @DisplayName("MT consume() when distinct events for one customer race should sum all accruals with retry")
    void consume_whenDistinctEventsForSameCustomerRace_shouldSumAllAccruals() throws Exception {
        long customerId = 700_000L + Math.abs(UUID.randomUUID().getLeastSignificantBits() % 90_000L);
        long baseOrderId = 800_000L + Math.abs(UUID.randomUUID().getLeastSignificantBits() % 90_000L);
        BigDecimal unitAmount = new BigDecimal("50.00");

        List<UUID> eventIds = new ArrayList<>();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < THREADS; i++) {
            UUID eventId = UUID.randomUUID();
            eventIds.add(eventId);
            OrderCreatedEvent event = order(baseOrderId + i, customerId, unitAmount);
            tasks.add(() -> {
                for (int attempt = 0; attempt < 8; attempt++) {
                    try {
                        inbox.consume(eventId, () -> points.accrue(event));
                        return null;
                    } catch (OptimisticLockingFailureException | DataIntegrityViolationException ex) {
                        if (attempt == 7) {
                            throw ex;
                        }
                    }
                }
                return null;
            });
        }

        List<Throwable> failures = runBurstTasks(tasks);
        assertThat(failures).isEmpty();

        long expectedTotal = unitAmount.multiply(BigDecimal.valueOf(THREADS)).longValueExact();
        assertThat(balances.findById(customerId)).hasValueSatisfying(
                balance -> assertThat(balance.getBalance()).isEqualTo(expectedTotal));
        for (int i = 0; i < THREADS; i++) {
            assertThat(ledger.findByOrderIdAndKind(baseOrderId + i, LedgerEntryKind.ACCRUAL)).isPresent();
            assertInboxRecordedOnce(eventIds.get(i));
        }
    }

    private List<Throwable> runBurst(int threads, Callable<Void> task) throws Exception {
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            tasks.add(task);
        }
        return runBurstTasks(tasks);
    }

    private List<Throwable> runBurstTasks(List<Callable<Void>> tasks) throws Exception {
        int n = tasks.size();
        CountDownLatch ready = new CountDownLatch(n);
        CountDownLatch gate = new CountDownLatch(1);
        List<Throwable> failures = new ArrayList<>();

        try (ExecutorService pool = Executors.newFixedThreadPool(n)) {
            List<Future<Void>> futures = new ArrayList<>();
            for (Callable<Void> task : tasks) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
                    assertThat(gate.await(15, TimeUnit.SECONDS)).isTrue();
                    return task.call();
                }));
            }
            assertThat(ready.await(15, TimeUnit.SECONDS)).isTrue();
            gate.countDown();
            for (Future<Void> future : futures) {
                try {
                    future.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    failures.add(e.getCause());
                }
            }
        }
        return failures;
    }

    private void assertInboxRecordedOnce(UUID eventId) {
        List<String> tables = jdbc.queryForList(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE '%inbox%'",
                String.class);
        assertThat(tables).isNotEmpty();
        String table = tables.getFirst();
        List<String> columns = jdbc.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = ? AND data_type = 'uuid'",
                String.class, table);
        if (!columns.isEmpty()) {
            Long count = jdbc.queryForObject(
                    "SELECT count(*) FROM " + table + " WHERE " + columns.getFirst() + " = ?",
                    Long.class, eventId);
            assertThat(count).isEqualTo(1L);
        }
    }

    private static OrderCreatedEvent order(long orderId, long customerId, BigDecimal amount) {
        return new OrderCreatedEvent(orderId, customerId, "test@example.com",
                List.of(new OrderLine("sku-1", 1, amount)), amount, "EUR", NOW);
    }
}
