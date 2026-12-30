package example.cqrs;

import example.cqrs.command.Product;
import example.cqrs.command.ProductCommand;
import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.query.ProductView;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.Reconciler;
import example.cqrs.reconcile.Reconciler.Mode;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/** Loses one change of each kind and shows the reconciler putting it right. */
final class Demo {

    static final Duration GRACE_PERIOD = Duration.ofMillis(300);

    private final Application app;
    private final PrintStream out;
    private final Duration convergenceTimeout;
    /** Has no grace period, so it reports every difference that exists right now. */
    private final Reconciler strictCheck;

    Demo(Application app, PrintStream out, Duration convergenceTimeout) {
        this.app = app;
        this.out = out;
        this.convergenceTimeout = convergenceTimeout;
        this.strictCheck = new Reconciler(app.writeStore, app.readStore, Duration.ZERO, Clock.systemUTC());
    }

    /** Returns the process exit status: 0 if the stores match at the end, otherwise 1. */
    int run() throws InterruptedException {
        UUID keyboard = UUID.randomUUID();
        UUID mouse = UUID.randomUUID();

        heading("1. Normal flow: the read store catches up when the relay runs");
        app.commands.handle(new CreateProduct(keyboard, "Keyboard", 4999, 10));
        out.println("Created Keyboard; relay has not run yet:");
        printStores();
        app.relay.runOnce();
        out.println("After the relay:");
        printStores();

        loseAndRepair("2. Lost insert", new CreateProduct(mouse, "Mouse", 1999, 25));
        loseAndRepair("3. Lost update", new UpdateProduct(keyboard, "Keyboard", 3999, 10));
        loseAndRepair("4. Lost delete", new DeleteProduct(mouse));

        heading("5. Background processing: no manual steps");
        try (var workers = new BackgroundWorkers(app.relay, Duration.ofMillis(50),
                app.reconciler, Duration.ofMillis(200), this::printReport)) {
            app.channel.dropNext();
            app.commands.handle(new UpdateProduct(keyboard, "Keyboard", 3999, 7));
            out.println("Keyboard quantity set to 7; its event will be lost. Waiting...");
            awaitConvergence();
        }
        printStores();

        return finalCheck();
    }

    private void loseAndRepair(String title, ProductCommand command) throws InterruptedException {
        heading(title);
        app.channel.dropNext();
        app.commands.handle(command);
        app.relay.runOnce();
        out.println("The event was marked published but never arrived:");
        printStores();

        Thread.sleep(GRACE_PERIOD.plusMillis(50)); // until then it could be normal delay
        printReport(app.reconciler.run(Mode.REPAIR));
        out.println("After reconciliation:");
        printStores();
    }

    private void awaitConvergence() throws InterruptedException {
        Instant deadline = Instant.now().plus(convergenceTimeout);
        while (strictCheck.run(Mode.DETECT_ONLY).hasDrift() && Instant.now().isBefore(deadline)) {
            Thread.sleep(50);
        }
    }

    private int finalCheck() {
        heading("Final check");
        DriftReport report = strictCheck.run(Mode.DETECT_ONLY);
        if (report.hasDrift()) {
            printReport(report);
            out.println("FAILED: the stores still differ.");
            return 1;
        }
        out.println("OK: the stores match (" + report.productsCompared() + " products compared, "
                + "including deleted ones).");
        return 0;
    }

    private void heading(String text) {
        out.println();
        out.println("=== " + text + " ===");
    }

    private void printStores() {
        out.println("  write store:");
        for (Product p : app.writeStore.findAll()) {
            printRow(p.name(), p.priceCents(), p.quantity(), p.version(), p.deleted());
        }
        out.println("  read store:");
        var views = app.readStore.findAll();
        if (views.isEmpty()) {
            out.println("    (empty)");
        }
        for (ProductView v : views) {
            printRow(v.name(), v.priceCents(), v.quantity(), v.version(), v.deleted());
        }
    }

    private void printRow(String name, long priceCents, int quantity, long version, boolean deleted) {
        out.printf("    %-10s $%d.%02d  qty %-3d v%d%s%n", name, priceCents / 100, priceCents % 100,
                quantity, version, deleted ? "  (deleted)" : "");
    }

    private void printReport(DriftReport report) {
        for (DriftReport.Entry entry : report.entries()) {
            var drift = entry.drift();
            out.printf("  >> reconciler: %s, read %s, write %s -> %s%n", drift.type(),
                    version(drift.readVersion()), version(drift.writeVersion()), entry.outcome());
        }
    }

    private static String version(Long version) {
        return version == null ? "missing" : "v" + version;
    }
}
