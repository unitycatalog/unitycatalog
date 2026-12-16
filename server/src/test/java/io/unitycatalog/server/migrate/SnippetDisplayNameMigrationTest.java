package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import io.unitycatalog.server.migrate.SchemaMigrator.DatabaseKind;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Verifies that the additive snippet display-name migration retains existing rows. */
class SnippetDisplayNameMigrationTest {
  @TempDatabase(empty = true)
  TestDatabase db;

  @Test
  void new_source_and_snippet_omit_retired_required_columns() throws Exception {
    new SchemaMigrator(db.dataSource()).upgradeSchema();
    UUID source = UUID.randomUUID();
    UUID snippet = UUID.randomUUID();
    Timestamp now = Timestamp.from(Instant.now());
    try (Connection connection = db.dataSource().getConnection();
        PreparedStatement insertSource =
            connection.prepareStatement(
                "insert into uc_knowledge_sources (id, display_name, create_time, update_time)"
                    + " values (?, ?, ?, ?)");
        PreparedStatement insertSnippet =
            connection.prepareStatement(
                "insert into uc_snippets (id, source_id, external_id, display_name, content_hash,"
                    + " create_time) values (?, ?, ?, ?, ?, ?)")) {
      uuid(insertSource, 1, source);
      insertSource.setString(2, "New source");
      insertSource.setTimestamp(3, now);
      insertSource.setTimestamp(4, now);
      assertThat(insertSource.executeUpdate()).isEqualTo(1);
      uuid(insertSnippet, 1, snippet);
      uuid(insertSnippet, 2, source);
      insertSnippet.setString(3, "new");
      insertSnippet.setString(4, "New title");
      insertSnippet.setString(5, "b".repeat(64));
      insertSnippet.setTimestamp(6, now);
      assertThat(insertSnippet.executeUpdate()).isEqualTo(1);
    }
  }

  private void uuid(PreparedStatement statement, int position, UUID value) throws Exception {
    if (DatabaseKind.of(db.dataSource()) == DatabaseKind.MYSQL) {
      statement.setBytes(
          position,
          ByteBuffer.allocate(16)
              .putLong(value.getMostSignificantBits())
              .putLong(value.getLeastSignificantBits())
              .array());
    } else {
      statement.setObject(position, value);
    }
  }
}
