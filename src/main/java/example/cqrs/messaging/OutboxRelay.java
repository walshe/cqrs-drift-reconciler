package example.cqrs.messaging;

import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry.Status;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/** Moves events from the outbox to the channel, at least once each. */
public final class OutboxRelay {

    private static final Logger LOG = System.getLogger(OutboxRelay.class.getName());

    private final WriteStore store;
    private final EventChannel channel;
    private final int maxAttempts;

    public OutboxRelay(WriteStore store, EventChannel channel, int maxAttempts) {
        this.store = store;
        this.channel = channel;
        this.maxAttempts = maxAttempts;
    }

    /** Tries each pending event once. A failing event does not hold up the others. */
    public void runOnce() {
        for (OutboxEntry entry : store.outboxEntries(Status.PENDING)) {
            // A crash after send() but before recordAttempt() causes a duplicate, which the projector ignores.
            store.recordAttempt(entry.seq(), deliver(entry));
        }
    }

    private Status deliver(OutboxEntry entry) {
        try {
            channel.send(entry.event());
            return Status.PUBLISHED;
        } catch (RuntimeException e) {
            boolean exhausted = entry.attempts() + 1 >= maxAttempts;
            LOG.log(Level.DEBUG, "Delivery of outbox entry " + entry.seq() + " failed", e);
            return exhausted ? Status.FAILED : Status.PENDING;
        }
    }
}
