package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.messaging.OutboxEntry.Status;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ProductView;
import example.cqrs.query.Projector;
import example.cqrs.query.ReadStore;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ProjectionTest {

    private final Application app = new Application(Duration.ZERO, new TestClock());
    private final UUID id = UUID.randomUUID();

    @AfterEach
    void close() {
        app.close();
    }

    @Test
    void queriesSeeChangesOnlyAfterTheRelayRuns() {
        app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        assertTrue(app.queries.byId(id).isEmpty());

        app.relay.runOnce();
        ProductView lamp = new ProductView(id, "Lamp", 1000, 5, 1, false);
        assertEquals(lamp, app.queries.byId(id).orElseThrow());
        assertEquals(List.of(lamp), app.queries.all());

        app.commands.handle(new UpdateProduct(id, "Lamp", 900, 5));
        assertEquals(1000, app.queries.byId(id).orElseThrow().priceCents());
        app.relay.runOnce();
        assertEquals(900, app.queries.byId(id).orElseThrow().priceCents());
    }

    @Test
    void deletedProductsAreHiddenButKeptAsTombstones() {
        app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        app.commands.handle(new DeleteProduct(id));
        app.relay.runOnce();

        assertTrue(app.queries.byId(id).isEmpty());
        assertTrue(app.queries.all().isEmpty());
        assertTrue(app.readStore.find(id).orElseThrow().deleted());
    }

    @Test
    void commandsSucceedWhileTheReadStoreIsUnavailable() {
        app.readDatabase.execute("ALTER TABLE product_view RENAME TO offline");
        app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        app.relay.runOnce();
        assertEquals(1, entries(Status.PENDING));

        app.readDatabase.execute("ALTER TABLE offline RENAME TO product_view");
        app.relay.runOnce();
        assertEquals(1, entries(Status.PUBLISHED));
        assertTrue(app.queries.byId(id).isPresent());
    }

    @Test
    void failingEventIsAbandonedAfterItsLastAttemptWithoutBlockingOthers() {
        UUID other = UUID.randomUUID();
        app.channel.fail(id, Application.MAX_DELIVERY_ATTEMPTS);
        app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        app.commands.handle(new CreateProduct(other, "Chair", 1000, 5));

        app.relay.runOnce();
        assertTrue(app.queries.byId(other).isPresent());
        for (int attempt = 2; attempt <= Application.MAX_DELIVERY_ATTEMPTS; attempt++) {
            assertEquals(1, entries(Status.PENDING));
            app.relay.runOnce();
        }
        assertEquals(1, entries(Status.FAILED));

        app.relay.runOnce(); // delivery would succeed now, but the event is no longer tried
        assertTrue(app.queries.byId(id).isEmpty());
    }

    @Test
    void droppedEventIsMarkedPublishedButNeverApplied() {
        app.channel.dropNext();
        app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        app.relay.runOnce();

        assertEquals(1, entries(Status.PUBLISHED));
        assertTrue(app.readStore.findAll().isEmpty());
    }

    @Test
    void duplicateAndOutOfOrderEventsHaveNoEffect() {
        app.projector.apply(event(1, "one", false));
        app.projector.apply(event(3, "three", false));
        app.projector.apply(event(3, "three", false));
        app.projector.apply(event(2, "two", false));

        assertEquals(List.of(new ProductView(id, "three", 1, 1, 3, false)), app.readStore.findAll());
    }

    @Test
    void lateEventDoesNotResurrectADeletedProduct() {
        app.projector.apply(event(3, "three", true));
        app.projector.apply(event(2, "two", false));

        assertTrue(app.queries.byId(id).isEmpty());
        assertEquals(3, app.readStore.find(id).orElseThrow().version());
    }

    @Test
    void newerEventWinsWhenAnOlderOneIsInsertedMidway() {
        var racingStore = new ReadStore(app.readDatabase) {
            @Override
            public boolean insertIfAbsent(ProductView view) {
                super.insertIfAbsent(new ProductView(id, "one", 1, 1, 1, false)); // another writer gets in first
                return super.insertIfAbsent(view);
            }
        };

        new Projector(racingStore).apply(event(2, "two", false));

        assertEquals(2, app.readStore.find(id).orElseThrow().version());
    }

    private ProductEvent event(long version, String name, boolean deleted) {
        return new ProductEvent(id, version, name, 1, 1, deleted);
    }

    private int entries(Status status) {
        return app.writeStore.outboxEntries(status).size();
    }
}
