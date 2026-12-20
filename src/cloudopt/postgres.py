"""PostgreSQL through Spark's JVM (the JDBC driver baked into the image).

Spark's JDBC writer appends and overwrites tables but cannot run DDL; this connection
runs the rest (schemas, swaps, indexes, counts). Used by 04b and the phase 6 jobs.
"""

from __future__ import annotations


class Postgres:
    """A plain JDBC connection through Spark's JVM, for the DDL Spark's writer cannot run."""

    def __init__(self, spark, url: str, user: str, password: str) -> None:
        jvm = spark.sparkContext._jvm
        try:
            jvm.java.lang.Class.forName("org.postgresql.Driver")
        except Exception as error:  # py4j wraps ClassNotFoundException
            raise SystemExit(
                "PostgreSQL JDBC driver missing from the Spark image. Rebuild it: docker compose build notebook"
            ) from error
        properties = jvm.java.util.Properties()
        properties.setProperty("user", user)
        properties.setProperty("password", password)
        self.connection = jvm.java.sql.DriverManager.getConnection(url, properties)

    def execute(self, *statements: str) -> None:
        """Run the statements in one transaction."""
        self.connection.setAutoCommit(False)
        statement = self.connection.createStatement()
        try:
            for sql in statements:
                statement.execute(sql)
            self.connection.commit()
        except Exception:
            self.connection.rollback()
            raise
        finally:
            statement.close()
            self.connection.setAutoCommit(True)

    def count(self, table: str) -> int:
        statement = self.connection.createStatement()
        try:
            result = statement.executeQuery(f"SELECT count(*) FROM {table}")
            result.next()
            return int(result.getLong(1))
        finally:
            statement.close()

    def close(self) -> None:
        self.connection.close()

    def query(self, sql: str) -> list[tuple]:
        """Rows of a SELECT, as tuples of strings (NULL -> None)."""
        statement = self.connection.createStatement()
        try:
            result = statement.executeQuery(sql)
            width = result.getMetaData().getColumnCount()
            rows = []
            while result.next():
                rows.append(tuple(result.getString(i) for i in range(1, width + 1)))
            return rows
        finally:
            statement.close()
