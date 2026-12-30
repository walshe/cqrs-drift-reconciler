package example.cqrs.command;

import example.cqrs.Database;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.ProductEvent;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The source of truth: products, plus the outbox of events describing their changes. */
public final class WriteStore {

    private final Database database;

    public WriteStore(Database database) {
        this.database = database;
    }

    /** Stores a new product and its event in one transaction. */
    public void insert(Product product) {
        database.inTransaction(connection -> {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO products (id, name, price_cents, quantity, version, deleted, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""")) {
                insert.setObject(1, product.id());
                insert.setString(2, product.name());
                insert.setLong(3, product.priceCents());
                insert.setInt(4, product.quantity());
                insert.setLong(5, product.version());
                insert.setBoolean(6, product.deleted());
                insert.setObject(7, product.updatedAt());
                insert.executeUpdate();
            } catch (SQLException e) {
                if (Database.isDuplicateKey(e)) {
                    // Tombstones keep their id, so ids of deleted products are caught here too.
                    throw new CommandRejectedException("Product id " + product.id() + " has already been used");
                }
                throw e;
            }
            appendToOutbox(connection, product);
            return null;
        });
    }

    /** Stores the next version and its event in one transaction, unless someone else got there first. */
    public void update(Product next) {
        database.inTransaction(connection -> {
            try (var update = connection.prepareStatement("""
                    UPDATE products
                    SET name = ?, price_cents = ?, quantity = ?, version = ?, deleted = ?, updated_at = ?
                    WHERE id = ? AND version = ?""")) {
                update.setString(1, next.name());
                update.setLong(2, next.priceCents());
                update.setInt(3, next.quantity());
                update.setLong(4, next.version());
                update.setBoolean(5, next.deleted());
                update.setObject(6, next.updatedAt());
                update.setObject(7, next.id());
                update.setLong(8, next.version() - 1);
                if (update.executeUpdate() == 0) {
                    throw new ConflictException(next.id());
                }
            }
            appendToOutbox(connection, next);
            return null;
        });
    }

    private static void appendToOutbox(Connection connection, Product product) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO outbox (product_id, version, name, price_cents, quantity, deleted)
                VALUES (?, ?, ?, ?, ?, ?)""")) {
            insert.setObject(1, product.id());
            insert.setLong(2, product.version());
            insert.setString(3, product.name());
            insert.setLong(4, product.priceCents());
            insert.setInt(5, product.quantity());
            insert.setBoolean(6, product.deleted());
            insert.executeUpdate();
        }
    }

    public Optional<Product> find(UUID id) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM products WHERE id = ?")) {
                select.setObject(1, id);
                try (var rows = select.executeQuery()) {
                    return rows.next() ? Optional.of(toProduct(rows)) : Optional.empty();
                }
            }
        });
    }

    /** All products, including tombstones. */
    public List<Product> findAll() {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM products ORDER BY id");
                 var rows = select.executeQuery()) {
                List<Product> products = new ArrayList<>();
                while (rows.next()) {
                    products.add(toProduct(rows));
                }
                return products;
            }
        });
    }

    public List<OutboxEntry> outboxEntries(OutboxEntry.Status status) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM outbox WHERE status = ? ORDER BY seq")) {
                select.setString(1, status.name());
                try (var rows = select.executeQuery()) {
                    List<OutboxEntry> entries = new ArrayList<>();
                    while (rows.next()) {
                        entries.add(new OutboxEntry(rows.getLong("seq"), toEvent(rows), rows.getInt("attempts")));
                    }
                    return entries;
                }
            }
        });
    }

    /** Records the result of one delivery attempt. */
    public void recordAttempt(long seq, OutboxEntry.Status newStatus) {
        database.inTransaction(connection -> {
            try (var update = connection.prepareStatement(
                    "UPDATE outbox SET status = ?, attempts = attempts + 1 WHERE seq = ?")) {
                update.setString(1, newStatus.name());
                update.setLong(2, seq);
                return update.executeUpdate();
            }
        });
    }

    private static Product toProduct(ResultSet row) throws SQLException {
        return new Product(row.getObject("id", UUID.class), row.getString("name"), row.getLong("price_cents"),
                row.getInt("quantity"), row.getLong("version"), row.getBoolean("deleted"),
                row.getObject("updated_at", Instant.class));
    }

    private static ProductEvent toEvent(ResultSet row) throws SQLException {
        return new ProductEvent(row.getObject("product_id", UUID.class), row.getLong("version"),
                row.getString("name"), row.getLong("price_cents"), row.getInt("quantity"),
                row.getBoolean("deleted"));
    }
}
