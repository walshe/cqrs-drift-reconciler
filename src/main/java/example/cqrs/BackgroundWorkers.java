package example.cqrs;

import example.cqrs.messaging.OutboxRelay;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.Reconciler;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Runs the relay and the reconciler periodically until closed. */
public final class BackgroundWorkers implements AutoCloseable {

    private static final Logger LOG = System.getLogger(BackgroundWorkers.class.getName());

    private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);

    /** @param onDrift receives each report that contains drift; a real system would raise an alert */
    public BackgroundWorkers(OutboxRelay relay, Duration relayInterval,
                             Reconciler reconciler, Duration reconcileInterval,
                             Consumer<DriftReport> onDrift) {
        schedule("relay", relayInterval, relay::runOnce);
        schedule("reconciler", reconcileInterval, () -> {
            DriftReport report = reconciler.run(Reconciler.Mode.REPAIR);
            if (report.hasDrift()) {
                onDrift.accept(report);
            }
        });
    }

    private void schedule(String name, Duration interval, Runnable task) {
        Runnable guarded = () -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                // An exception that escaped would silently cancel all later runs.
                LOG.log(Level.WARNING, "The " + name + " run failed and will be retried: " + e.getMessage());
            }
        };
        executor.scheduleWithFixedDelay(guarded, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
