package example.cqrs.query;

import example.cqrs.Database;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * The eventually consistent store. Every write is a single guarded statement that returns whether
 * it took effect, so projection and repair can run at the same time.
 */
public class ReadStore {

    private static final String UPDATE = """
            UPDATE product_view SET name = ?, price_cents = ?, quantity = ?, version = ?, deleted = ?
            WHERE id = ? AND version """;

    private final Database database;

    public ReadStore(Database database) {
        this.database = database;
    }

    public Optional<ProductView> find(UUID id) {
        return select("WHERE id = ?", id).stream().findFirst();
    }

    /** All rows, including tombstones. */
    public List<ProductView> findAll() {
        return select("ORDER BY id");
    }

    public List<ProductView> findLive() {
        return select("WHERE NOT deleted ORDER BY name, id");
    }

    public boolean insertIfAbsent(ProductView view) {
        return database.inTransaction(connection -> {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO product_view (name, price_cents, quantity, version, deleted, id)
                    VALUES (?, ?, ?, ?, ?, ?)""")) {
                bind(insert, view);
                return insert.executeUpdate() == 1;
            } catch (SQLException e) {
                if (Database.isDuplicateKey(e)) {
                    return false;
                }
                throw e;
            }
        });
    }

    /** Projection guard: only ever moves a row forward. */
    public boolean updateIfOlder(ProductView view) {
        return update("< ?", view, view.version());
    }

    /** Repair guard: replaces the row only if it is still at the version that was observed. */
    public boolean replaceIfAtVersion(ProductView view, long observedVersion) {
        return update("= ?", view, observedVersion);
    }

    public boolean deleteIfAtVersion(UUID id, long observedVersion) {
        return database.inTransaction(connection -> {
            try (var delete = connection.prepareStatement("DELETE FROM product_view WHERE id = ? AND version = ?")) {
                delete.setObject(1, id);
                delete.setLong(2, observedVersion);
                return delete.executeUpdate() == 1;
            }
        });
    }

    private boolean update(String versionCondition, ProductView view, long version) {
        return database.inTransaction(connection -> {
            try (var update = connection.prepareStatement(UPDATE + versionCondition)) {
                bind(update, view);
                update.setLong(7, version);
                return update.executeUpdate() == 1;
            }
        });
    }

    private static void bind(PreparedStatement statement, ProductView view) throws SQLException {
        statement.setString(1, view.name());
        statement.setLong(2, view.priceCents());
        statement.setInt(3, view.quantity());
        statement.setLong(4, view.version());
        statement.setBoolean(5, view.deleted());
        statement.setObject(6, view.id());
    }

    private List<ProductView> select(String clause, Object... parameters) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM product_view " + clause)) {
                for (int i = 0; i < parameters.length; i++) {
                    select.setObject(i + 1, parameters[i]);
                }
                try (var rows = select.executeQuery()) {
                    List<ProductView> views = new ArrayList<>();
                    while (rows.next()) {
                        views.add(new ProductView(rows.getObject("id", UUID.class), rows.getString("name"),
                                rows.getLong("price_cents"), rows.getInt("quantity"),
                                rows.getLong("version"), rows.getBoolean("deleted")));
                    }
                    return views;
                }
            }
        });
    }
}
