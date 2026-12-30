package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.DriftType;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class BackgroundWorkersTest {

    private static final Duration INTERVAL = Duration.ofMillis(10);

    private final UUID id = UUID.randomUUID();
    private final Queue<DriftReport> reports = new ConcurrentLinkedQueue<>();

    @Test
    void lostEventIsCorrectedAutomatically() throws Exception {
        try (var app = new Application(Duration.ofMillis(50), Clock.systemUTC());
             var workers = start(app)) {
            app.channel.dropNext();
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));

            await(() -> app.queries.byId(id).isPresent() && !reports.isEmpty());

            assertEquals(DriftType.MISSED_INSERT, reports.element().entries().getFirst().drift().type());
        }
    }

    @Test
    void workersKeepRunningAfterErrors() throws Exception {
        var failedScans = new AtomicInteger();
        // The first scans throw out of the reconciler run itself, as when the read store is offline.
        try (var app = new Application(Duration.ZERO, Clock.systemUTC(), database -> new ReadStore(database) {
            @Override
            public List<ProductView> findAll() {
                if (failedScans.get() < 3) {
                    failedScans.incrementAndGet();
                    throw new IllegalStateException("Injected read store outage");
                }
                return super.findAll();
            }
        })) {
            app.channel.dropNext();
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
            app.relay.runOnce();

            try (var workers = start(app)) {
                await(() -> app.queries.byId(id).isPresent());
            }
            assertEquals(3, failedScans.get());
        }
    }

    private BackgroundWorkers start(Application app) {
        return new BackgroundWorkers(app.relay, INTERVAL, app.reconciler, INTERVAL, reports::add);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), "condition was not met in time");
    }
}
