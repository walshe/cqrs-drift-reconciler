package example.cqrs.messaging;

/**
 * Carries events from the write side to the read side; stands in for a message broker.
 * The direct, fault-free channel is simply {@code projector::apply}.
 */
@FunctionalInterface
public interface EventChannel {

    /** Returning normally means "accepted"; throwing means "try again later". */
    void send(ProductEvent event);
}
