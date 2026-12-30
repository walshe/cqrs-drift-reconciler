package example.cqrs;

import java.time.Clock;
import java.time.Duration;

public final class Main {

    public static void main(String[] args) throws InterruptedException {
        int status;
        try (var app = new Application(Demo.GRACE_PERIOD, Clock.systemUTC())) {
            status = new Demo(app, System.out, Duration.ofSeconds(10)).run();
        }
        if (status != 0) {
            System.exit(status);
        }
    }
}
