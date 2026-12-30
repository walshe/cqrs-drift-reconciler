package example.cqrs.query;

import example.cqrs.messaging.ProductEvent;

/** Applies events to the read store. Duplicate and out-of-order events have no effect. */
public final class Projector {

    private final ReadStore store;

    public Projector(ReadStore store) {
        this.store = store;
    }

    public void apply(ProductEvent event) {
        ProductView view = new ProductView(event.productId(), event.name(), event.priceCents(),
                event.quantity(), event.version(), event.deleted());

        if (store.updateIfOlder(view) || store.insertIfAbsent(view)) {
            return;
        }
        // The row exists. Usually it is as new as this event, but another writer may have inserted an
        // older version between the two statements above, so check once more.
        store.updateIfOlder(view);
    }
}
