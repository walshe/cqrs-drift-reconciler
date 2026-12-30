package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

class DatabaseTest {

    @Test
    void theTwoStoresAreSeparateDatabases() {
        try (var write = Database.writeSide(); var read = Database.readSide()) {
            write.execute("SELECT * FROM products");
            write.execute("SELECT * FROM outbox");
            read.execute("SELECT * FROM product_view");

            assertThrows(Database.DatabaseException.class, () -> write.execute("SELECT * FROM product_view"));
            assertThrows(Database.DatabaseException.class, () -> read.execute("SELECT * FROM products"));
        }
    }
}
