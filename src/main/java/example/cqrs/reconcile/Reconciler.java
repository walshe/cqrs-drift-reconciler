package example.cqrs.reconcile;

import example.cqrs.command.Product;
import example.cqrs.command.WriteStore;
import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.DriftReport.Drift;
import example.cqrs.reconcile.DriftReport.Entry;
import example.cqrs.reconcile.DriftReport.Outcome;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Finds and repairs differences between the stores. It compares actual state rather than events, so
 * it catches drift whatever the cause. The write store is always right and is never modified.
 */
public final class Reconciler {

    public enum Mode { DETECT_ONLY, REPAIR }

    private static final Logger LOG = System.getLogger(Reconciler.class.getName());

    private final WriteStore writeStore;
    private final ReadStore readStore;
    private final Duration gracePeriod;
    private final Clock clock;

    public Reconciler(WriteStore writeStore, ReadStore readStore, Duration gracePeriod, Clock clock) {
        this.writeStore = writeStore;
        this.readStore = readStore;
        this.gracePeriod = gracePeriod;
        this.clock = clock;
    }

    public DriftReport run(Mode mode) {
        Detection detection = detect();
        List<Entry> entries = detection.drifts().stream()
                .map(drift -> new Entry(drift, mode == Mode.REPAIR ? repair(drift) : Outcome.DETECTED))
                .toList();
        return new DriftReport(detection.productsCompared(), entries);
    }

    record Detection(int productsCompared, List<Drift> drifts) {
    }

    Detection detect() {
        Instant graceCutoff = clock.instant().minus(gracePeriod);

        // Order matters: read store first. Read rows come from committed writes, so the later write scan
        // must include each of them at the same or a newer version. The reverse order would report false
        // PHANTOM and AHEAD drift for anything projected between the scans.
        Map<UUID, ProductView> views = readStore.findAll().stream()
                .collect(Collectors.toMap(ProductView::id, Function.identity()));
        Map<UUID, Product> products = writeStore.findAll().stream()
                .collect(Collectors.toMap(Product::id, Function.identity()));

        var ids = new TreeSet<>(products.keySet());
        ids.addAll(views.keySet());

        List<Drift> drifts = new ArrayList<>();
        for (UUID id : ids) {
            Product product = products.get(id);
            ProductView view = views.get(id);
            classify(product, view)
                    .filter(type -> !mayStillBeInFlight(type, product, graceCutoff))
                    .ifPresent(type -> drifts.add(new Drift(id, type,
                            view == null ? null : view.version(),
                            product == null ? null : product.version())));
        }
        return new Detection(ids.size(), drifts);
    }

    private static Optional<DriftType> classify(Product product, ProductView view) {
        if (product == null) {
            return Optional.of(DriftType.PHANTOM);
        }
        if (view == null) {
            return Optional.of(DriftType.MISSED_INSERT);
        }
        if (view.version() < product.version()) {
            return Optional.of(product.deleted() ? DriftType.MISSED_DELETE : DriftType.MISSED_UPDATE);
        }
        if (view.version() > product.version()) {
            return Optional.of(DriftType.AHEAD);
        }
        return view.equals(toView(product)) ? Optional.empty() : Optional.of(DriftType.CORRUPTED);
    }

    /** Only a missing change can be explained by normal delay; the other types are always wrong. */
    private static boolean mayStillBeInFlight(DriftType type, Product product, Instant graceCutoff) {
        return switch (type) {
            case MISSED_INSERT, MISSED_UPDATE, MISSED_DELETE -> product.updatedAt().isAfter(graceCutoff);
            case CORRUPTED, AHEAD, PHANTOM -> false;
        };
    }

    /**
     * Writes the current truth, but only if the read row is still at the observed version. If the
     * projector has changed it since, nothing happens and the next run looks again.
     */
    Outcome repair(Drift drift) {
        try {
            Optional<ProductView> truth = writeStore.find(drift.productId()).map(Reconciler::toView);
            boolean applied;
            if (truth.isEmpty()) {
                applied = readStore.deleteIfAtVersion(drift.productId(), drift.readVersion());
            } else if (drift.readVersion() == null) {
                applied = readStore.insertIfAbsent(truth.get());
            } else {
                applied = readStore.replaceIfAtVersion(truth.get(), drift.readVersion());
            }
            return applied ? Outcome.REPAIRED : Outcome.SKIPPED;
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "Could not repair product " + drift.productId() + ": " + e.getMessage());
            return Outcome.FAILED;
        }
    }

    private static ProductView toView(Product product) {
        return new ProductView(product.id(), product.name(), product.priceCents(), product.quantity(),
                product.version(), product.deleted());
    }
}
