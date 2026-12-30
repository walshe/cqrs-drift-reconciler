package example.cqrs.messaging;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/** Wraps a channel and injects faults on request. Without a request it only forwards. */
public final class FaultyChannel implements EventChannel {

    private final EventChannel delegate;
    private final AtomicBoolean dropNext = new AtomicBoolean();
    private final Map<UUID, Integer> failuresLeft = new ConcurrentHashMap<>();

    public FaultyChannel(EventChannel delegate) {
        this.delegate = delegate;
    }

    /** Silently loses the next event while reporting success. */
    public void dropNext() {
        dropNext.set(true);
    }

    /** Throws for the next {@code times} deliveries of this product's events. */
    public void fail(UUID productId, int times) {
        failuresLeft.put(productId, times);
    }

    @Override
    public void send(ProductEvent event) {
        if (dropNext.getAndSet(false)) {
            return;
        }
        int left = failuresLeft.getOrDefault(event.productId(), 0);
        if (left > 0) {
            failuresLeft.put(event.productId(), left - 1);
            throw new IllegalStateException("Injected delivery failure");
        }
        delegate.send(event);
    }
}
