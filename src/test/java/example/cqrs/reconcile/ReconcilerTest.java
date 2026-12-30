package example.cqrs.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Application;
import example.cqrs.TestClock;
import example.cqrs.command.Product;
import example.cqrs.command.ProductCommand;
import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.DriftReport.Drift;
import example.cqrs.reconcile.DriftReport.Entry;
import example.cqrs.reconcile.DriftReport.Outcome;
import example.cqrs.reconcile.Reconciler.Mode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ReconcilerTest {

    private static final Duration GRACE = Duration.ofSeconds(10);

    private final TestClock clock = new TestClock();
    private final Application app = new Application(GRACE, clock);

    private final UUID missedInsert = UUID.randomUUID();
    private final UUID missedUpdate = UUID.randomUUID();
    private final UUID missedDelete = UUID.randomUUID();
    private final UUID corrupted = UUID.randomUUID();
    private final UUID ahead = UUID.randomUUID();
    private final UUID phantom = UUID.randomUUID();
    private final UUID healthy = UUID.randomUUID();

    @AfterEach
    void close() {
        app.close();
    }

    @Test
    void matchingStoresHaveNoDrift() {
        deliver(create(healthy));
        clock.advance(GRACE);

        DriftReport report = app.reconciler.run(Mode.REPAIR);

        assertFalse(report.hasDrift());
        assertEquals(1, report.productsCompared());
    }

    @Test
    void detectOnlyClassifiesEveryTypeAndChangesNothing() {
        causeEveryTypeOfDrift();
        List<ProductView> readBefore = app.readStore.findAll();
        List<Product> writeBefore = app.writeStore.findAll();

        DriftReport report = app.reconciler.run(Mode.DETECT_ONLY);

        assertEquals(7, report.productsCompared());
        assertEquals(everyDriftWith(Outcome.DETECTED), byProduct(report));
        assertEquals(readBefore, app.readStore.findAll());
        assertEquals(writeBefore, app.writeStore.findAll());
    }

    @Test
    void repairCorrectsEveryTypeInOneRun() {
        causeEveryTypeOfDrift();
        List<Product> writeBefore = app.writeStore.findAll();

        assertEquals(everyDriftWith(Outcome.REPAIRED), byProduct(app.reconciler.run(Mode.REPAIR)));

        assertFalse(app.reconciler.run(Mode.DETECT_ONLY).hasDrift());
        assertEquals(writeBefore, app.writeStore.findAll());
        // Compare contents independently of the reconciler's own view of what matches.
        assertEquals(
                writeBefore.stream().map(p -> new ProductView(p.id(), p.name(), p.priceCents(), p.quantity(),
                        p.version(), p.deleted())).toList(),
                app.readStore.findAll());
    }

    @Test
    void missingChangesAreReportedOnlyOnceTheGracePeriodHasElapsed() {
        deliver(create(missedUpdate));
        deliver(create(missedDelete));
        clock.advance(GRACE);
        lose(create(missedInsert));
        lose(new UpdateProduct(missedUpdate, "Changed", 2, 2));
        lose(new DeleteProduct(missedDelete));

        clock.advance(GRACE.minusNanos(1));
        assertFalse(app.reconciler.run(Mode.REPAIR).hasDrift());

        clock.advance(Duration.ofNanos(1));
        assertEquals(3, app.reconciler.run(Mode.REPAIR).entries().size());
    }

    @Test
    void productThatWasNeverProjectedAndThenDeletedIsRepairedAsATombstone() {
        lose(create(missedInsert));
        lose(new DeleteProduct(missedInsert));
        clock.advance(GRACE);

        assertEquals(DriftType.MISSED_INSERT,
                app.reconciler.run(Mode.REPAIR).entries().getFirst().drift().type());

        assertTrue(app.readStore.find(missedInsert).orElseThrow().deleted());
        assertTrue(app.queries.byId(missedInsert).isEmpty());
    }

    @Test
    void eventAbandonedByTheRelayIsRepaired() {
        app.channel.fail(missedInsert, Application.MAX_DELIVERY_ATTEMPTS);
        app.commands.handle(create(missedInsert));
        for (int i = 0; i < Application.MAX_DELIVERY_ATTEMPTS; i++) {
            app.relay.runOnce();
        }
        clock.advance(GRACE);

        app.reconciler.run(Mode.REPAIR);

        assertTrue(app.queries.byId(missedInsert).isPresent());
    }

    @Test
    void repairDoesNotOverwriteANewerProjection() {
        deliver(create(missedUpdate));
        lose(new UpdateProduct(missedUpdate, "Second", 2, 2));
        clock.advance(GRACE);
        Drift observed = app.reconciler.detect().drifts().getFirst();

        deliver(new UpdateProduct(missedUpdate, "Third", 3, 3));

        assertEquals(Outcome.SKIPPED, app.reconciler.repair(observed));
        assertEquals(new ProductView(missedUpdate, "Third", 3, 3, 3, false),
                app.readStore.find(missedUpdate).orElseThrow());
    }

    @Test
    void insertRepairIsSkippedIfTheDelayedEventArrivesFirst() {
        lose(create(missedInsert));
        clock.advance(GRACE);
        Drift observed = app.reconciler.detect().drifts().getFirst();

        app.projector.apply(new ProductEvent(missedInsert, 1, "Original", 1, 1, false));

        assertEquals(Outcome.SKIPPED, app.reconciler.repair(observed));
        assertFalse(app.reconciler.run(Mode.DETECT_ONLY).hasDrift());
    }

    @Test
    void delayedEventAfterRepairIsIgnored() {
        deliver(create(missedUpdate));
        lose(new UpdateProduct(missedUpdate, "Second", 2, 2));
        lose(new UpdateProduct(missedUpdate, "Third", 3, 3));
        clock.advance(GRACE);
        app.reconciler.run(Mode.REPAIR);

        app.projector.apply(new ProductEvent(missedUpdate, 2, "Second", 2, 2, false));

        assertEquals("Third", app.queries.byId(missedUpdate).orElseThrow().name());
        assertFalse(app.reconciler.run(Mode.DETECT_ONLY).hasDrift());
    }

    @Test
    void oneFailedRepairDoesNotStopTheOthers() {
        lose(create(missedInsert));
        lose(create(healthy));
        clock.advance(GRACE);
        var brokenForOne = new ReadStore(app.readDatabase) {
            @Override
            public boolean insertIfAbsent(ProductView view) {
                if (view.id().equals(missedInsert)) {
                    throw new IllegalStateException("Injected repair failure");
                }
                return super.insertIfAbsent(view);
            }
        };

        var entries = byProduct(new Reconciler(app.writeStore, brokenForOne, GRACE, clock).run(Mode.REPAIR));

        assertEquals(Outcome.FAILED, entries.get(missedInsert).outcome());
        assertEquals(Outcome.REPAIRED, entries.get(healthy).outcome());
    }

    private void causeEveryTypeOfDrift() {
        for (UUID id : List.of(missedUpdate, missedDelete, corrupted, ahead, healthy)) {
            deliver(create(id));
        }
        lose(create(missedInsert));
        lose(new UpdateProduct(missedUpdate, "Changed", 2, 2));
        lose(new DeleteProduct(missedDelete));
        app.readDatabase.execute("UPDATE product_view SET price_cents = 777 WHERE id = '" + corrupted + "'");
        app.readDatabase.execute("UPDATE product_view SET version = 9 WHERE id = '" + ahead + "'");
        app.readStore.insertIfAbsent(new ProductView(phantom, "Phantom", 1, 1, 1, false));
        clock.advance(GRACE);
    }

    private Map<UUID, Entry> everyDriftWith(Outcome outcome) {
        return List.of(
                        new Drift(missedInsert, DriftType.MISSED_INSERT, null, 1L),
                        new Drift(missedUpdate, DriftType.MISSED_UPDATE, 1L, 2L),
                        new Drift(missedDelete, DriftType.MISSED_DELETE, 1L, 2L),
                        new Drift(corrupted, DriftType.CORRUPTED, 1L, 1L),
                        new Drift(ahead, DriftType.AHEAD, 9L, 1L),
                        new Drift(phantom, DriftType.PHANTOM, 1L, null)).stream()
                .collect(Collectors.toMap(Drift::productId, drift -> new Entry(drift, outcome)));
    }

    private static Map<UUID, Entry> byProduct(DriftReport report) {
        return report.entries().stream()
                .collect(Collectors.toMap(entry -> entry.drift().productId(), Function.identity()));
    }

    private static CreateProduct create(UUID id) {
        return new CreateProduct(id, "Original", 1, 1);
    }

    private void deliver(ProductCommand command) {
        app.commands.handle(command);
        app.relay.runOnce();
    }

    private void lose(ProductCommand command) {
        app.channel.dropNext();
        deliver(command);
    }
}
