package example.cqrs;

import example.cqrs.command.ProductCommandHandler;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.FaultyChannel;
import example.cqrs.messaging.OutboxRelay;
import example.cqrs.query.ProductQueries;
import example.cqrs.query.Projector;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.Reconciler;
import java.time.Clock;
import java.time.Duration;
import java.util.function.Function;

/** Wires the components together by hand. */
public final class Application implements AutoCloseable {

    public static final int MAX_DELIVERY_ATTEMPTS = 3;

    public final Database writeDatabase = Database.writeSide();
    public final Database readDatabase = Database.readSide();
    public final WriteStore writeStore = new WriteStore(writeDatabase);
    public final ReadStore readStore;
    public final ProductCommandHandler commands;
    public final ProductQueries queries;
    public final Projector projector;
    public final FaultyChannel channel;
    public final OutboxRelay relay;
    public final Reconciler reconciler;

    public Application(Duration gracePeriod, Clock clock) {
        this(gracePeriod, clock, ReadStore::new);
    }

    /** Lets tests substitute a read store that misbehaves. */
    Application(Duration gracePeriod, Clock clock, Function<Database, ReadStore> readStoreFactory) {
        readStore = readStoreFactory.apply(readDatabase);
        commands = new ProductCommandHandler(writeStore, clock);
        queries = new ProductQueries(readStore);
        projector = new Projector(readStore);
        channel = new FaultyChannel(projector::apply);
        relay = new OutboxRelay(writeStore, channel, MAX_DELIVERY_ATTEMPTS);
        reconciler = new Reconciler(writeStore, readStore, gracePeriod, clock);
    }

    @Override
    public void close() {
        writeDatabase.close();
        readDatabase.close();
    }
}
