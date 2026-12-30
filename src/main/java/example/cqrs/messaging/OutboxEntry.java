package example.cqrs.messaging;

/** An event waiting in, or already processed from, the outbox. */
public record OutboxEntry(long seq, ProductEvent event, int attempts) {

    public enum Status { PENDING, PUBLISHED, FAILED }
}
