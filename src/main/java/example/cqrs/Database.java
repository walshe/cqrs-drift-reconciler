package example.cqrs;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;
import org.h2.jdbcx.JdbcDataSource;

/** One independent in-memory database. Every operation runs in its own transaction. */
public final class Database implements AutoCloseable {

    private static final String DUPLICATE_KEY = "23505";

    private final JdbcDataSource dataSource = new JdbcDataSource();

    private Database(String name, String... schema) {
        // The random suffix isolates instances; DB_CLOSE_DELAY keeps data while no connection is open.
        dataSource.setURL("jdbc:h2:mem:" + name + "-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        for (String statement : schema) {
            execute(statement);
        }
    }

    public static Database writeSide() {
        return new Database("write", """
                CREATE TABLE products (
                    id          UUID PRIMARY KEY,
                    name        VARCHAR NOT NULL,
                    price_cents BIGINT NOT NULL,
                    quantity    INT NOT NULL,
                    version     BIGINT NOT NULL,
                    deleted     BOOLEAN NOT NULL,
                    updated_at  TIMESTAMP(9) WITH TIME ZONE NOT NULL
                )""", """
                CREATE TABLE outbox (
                    seq         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    product_id  UUID NOT NULL,
                    version     BIGINT NOT NULL,
                    name        VARCHAR NOT NULL,
                    price_cents BIGINT NOT NULL,
                    quantity    INT NOT NULL,
                    deleted     BOOLEAN NOT NULL,
                    status      VARCHAR DEFAULT 'PENDING' NOT NULL,
                    attempts    INT DEFAULT 0 NOT NULL,
                    UNIQUE (product_id, version)
                )""");
    }

    public static Database readSide() {
        return new Database("read", """
                CREATE TABLE product_view (
                    id          UUID PRIMARY KEY,
                    name        VARCHAR NOT NULL,
                    price_cents BIGINT NOT NULL,
                    quantity    INT NOT NULL,
                    version     BIGINT NOT NULL,
                    deleted     BOOLEAN NOT NULL
                )""");
    }

    @FunctionalInterface
    public interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    /** Commits if the work returns normally; rolls back if it throws. */
    public <T> T inTransaction(Work<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                connection.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    public void execute(String sql) {
        inTransaction(connection -> {
            try (var statement = connection.createStatement()) {
                return statement.execute(sql);
            }
        });
    }

    public static boolean isDuplicateKey(SQLException e) {
        return DUPLICATE_KEY.equals(e.getSQLState());
    }

    @Override
    public void close() {
        try (Connection connection = dataSource.getConnection();
             var statement = connection.createStatement()) {
            statement.execute("SHUTDOWN");
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    public static final class DatabaseException extends RuntimeException {
        DatabaseException(SQLException cause) {
            super(cause.getMessage(), cause);
        }
    }
}
