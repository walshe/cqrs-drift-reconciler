package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class DemoTest {

    private final ByteArrayOutputStream output = new ByteArrayOutputStream();

    @Test
    void demoRepairsEachLostChangeAndSucceeds() throws Exception {
        try (var app = new Application(Demo.GRACE_PERIOD, Clock.systemUTC())) {
            assertEquals(0, run(app, Duration.ofSeconds(10)));
        }
        String text = output.toString();
        assertTrue(text.contains("MISSED_INSERT, read missing, write v1 -> REPAIRED"), text);
        assertTrue(text.contains("MISSED_UPDATE, read v1, write v2 -> REPAIRED"), text);
        assertTrue(text.contains("MISSED_DELETE, read v1, write v2 -> REPAIRED"), text);
        assertTrue(text.contains("MISSED_UPDATE, read v2, write v3 -> REPAIRED"), text);
    }

    @Test
    void demoFailsIfTheStoresStillDiffer() throws Exception {
        try (var app = new Application(Demo.GRACE_PERIOD, Clock.systemUTC(), database -> new ReadStore(database) {
            @Override
            public boolean replaceIfAtVersion(ProductView view, long observedVersion) {
                return false; // updates can never be repaired
            }
        })) {
            assertEquals(1, run(app, Duration.ofMillis(200)));
        }
        assertTrue(output.toString().contains("FAILED: the stores still differ."));
    }

    private int run(Application app, Duration timeout) throws InterruptedException {
        return new Demo(app, new PrintStream(output, true), timeout).run();
    }
}
