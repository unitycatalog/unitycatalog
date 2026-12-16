package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.EntityTagAssignment;
import io.unitycatalog.server.model.ListEntityTagAssignmentsResponse;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.ColumnInfoDAO;
import io.unitycatalog.server.persist.dao.EntityTagAssignmentDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.persist.model.TagEntityType;
import io.unitycatalog.server.persist.utils.RepositoryUtils;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import java.sql.Connection;
import java.sql.Statement;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.hibernate.Session;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class EntityTagAssignmentRepositoryTest {
  private static final String TABLE = "cat.sch.tbl";
  private static final String COLUMN = TABLE + ".phone";

  @TempDatabase private TestDatabase testDatabase;

  private Repositories repositories;
  private EntityTagAssignmentRepository tags;
  private SafeCloseable requestContext;
  private UUID catalogId;
  private UUID schemaId;
  private UUID tableId;
  private UUID volumeId;
  private TableInfoDAO table;

  @BeforeEach
  void setUp() {
    // The repository reads the caller from the request, as it does in a handler.
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    tags = repositories.getEntityTagAssignmentRepository();
    catalogId = UUID.randomUUID();
    schemaId = UUID.randomUUID();
    tableId = UUID.randomUUID();
    volumeId = UUID.randomUUID();
    table =
        TableInfoDAO.builder()
            .id(tableId)
            .schemaId(schemaId)
            .name("tbl")
            .type("EXTERNAL")
            .dataSourceFormat("DELTA")
            .url("s3://bucket/tbl")
            .createdAt(new Date())
            .build();
    inTransaction(
        session -> {
          session.persist(
              CatalogInfoDAO.builder().id(catalogId).name("cat").createdAt(new Date()).build());
          session.persist(
              SchemaInfoDAO.builder()
                  .id(schemaId)
                  .catalogId(catalogId)
                  .name("sch")
                  .createdAt(new Date())
                  .build());
          session.persist(table);
          // A column name may hold a dot; "cat.sch.tbl.a.b" names column "a.b".
          for (String column : List.of("phone", "email", "a.b")) {
            session.persist(column(column));
          }
          session.persist(
              VolumeInfoDAO.builder()
                  .id(volumeId)
                  .schemaId(schemaId)
                  .name("vol")
                  .volumeType("EXTERNAL")
                  .storageLocation("s3://bucket/vol")
                  .createdAt(new Date())
                  .build());
        });
  }

  @AfterEach
  void tearDown() {
    repositories.getOwnedCloudCredentialVendor().ifPresent(CloudCredentialVendor::close);
    requestContext.close();
  }

  @ParameterizedTest
  @CsvSource({
    "catalogs, cat, ",
    "schemas, cat.sch, ",
    "tables, cat.sch.tbl, ",
    "volumes, cat.sch.vol, ",
    "columns, cat.sch.tbl.phone, phone",
    "columns, cat.sch.tbl.a.b, a.b"
  })
  void testAssignmentLifecycle(String type, String name, String columnName) {
    EntityTagAssignment created = tags.createTagAssignment(assignment(type, name, "pii", null));
    assertThat(created.getEntityType()).isEqualTo(type);
    assertThat(created.getEntityName()).isEqualTo(name);
    assertThat(created.getTagValue()).as("a key-only tag").isEmpty();
    assertThat(created.getUpdateTime()).isNotNull();
    // Stored against the securable's id: the table's for a column, with the column's name.
    assertThat(storedRows()).hasSize(1);
    EntityTagAssignmentDAO row = storedRows().get(0);
    assertThat(row.getEntityId()).isEqualTo(expectedEntityId(TagEntityType.fromValue(type)));
    assertThat(row.getEntityType()).isEqualTo(type);
    assertThat(row.getColumnName()).isEqualTo(columnName == null ? "" : columnName);
    assertThat(tags.getTagAssignment(type, name, "pii")).isEqualTo(created);

    EntityTagAssignment updated = tags.updateTagValue(type, name, "pii", "ssn");
    assertThat(updated.getTagValue()).isEqualTo("ssn");
    assertThat(tags.getTagAssignment(type, name, "pii")).isEqualTo(updated);
    ListEntityTagAssignmentsResponse list =
        tags.listTagAssignments(type, name, Optional.empty(), Optional.empty());
    assertThat(list.getTagAssignments()).containsExactly(updated);
    assertThat(list.getNextPageToken()).isNull();

    tags.deleteTagAssignment(type, name, "pii");
    assertThat(storedRows()).isEmpty();
    assertError(
        () -> tags.getTagAssignment(type, name, "pii"), ErrorCode.NOT_FOUND, "is not assigned");
    // Not idempotent: deleting an absent key fails.
    assertError(
        () -> tags.deleteTagAssignment(type, name, "pii"), ErrorCode.NOT_FOUND, "is not assigned");
    assertError(
        () -> tags.updateTagValue(type, name, "pii", "x"), ErrorCode.NOT_FOUND, "is not assigned");
  }

  @Test
  void testOneAssignmentPerKeyPerEntity() {
    tags.createTagAssignment(assignment("tables", TABLE, "pii", "a"));
    assertError(
        () -> tags.createTagAssignment(assignment("tables", TABLE, "pii", "b")),
        ErrorCode.ALREADY_EXISTS,
        "Tag 'pii' is already assigned to tables cat.sch.tbl.");
    assertThat(tags.getTagAssignment("tables", TABLE, "pii").getTagValue()).isEqualTo("a");

    // The same key on the table's catalog, on the table's column and on another column are
    // separate assignments, and each entity lists only its own.
    tags.createTagAssignment(assignment("catalogs", "cat", "pii", null));
    tags.createTagAssignment(assignment("columns", COLUMN, "pii", null));
    tags.createTagAssignment(assignment("columns", TABLE + ".email", "pii", null));
    for (String[] entity :
        new String[][] {
          {"tables", TABLE}, {"catalogs", "cat"}, {"columns", COLUMN}, {"columns", TABLE + ".email"}
        }) {
      assertThat(
              tags.listTagAssignments(entity[0], entity[1], Optional.empty(), Optional.empty())
                  .getTagAssignments())
          .extracting(EntityTagAssignment::getEntityName)
          .containsExactly(entity[1]);
    }
  }

  @Test
  void testKeysAreCaseSensitive() {
    tags.createTagAssignment(assignment("tables", TABLE, "Sales", "a"));
    tags.createTagAssignment(assignment("tables", TABLE, "sales", "b"));

    assertThat(tags.getTagAssignment("tables", TABLE, "Sales").getTagValue()).isEqualTo("a");
    assertThat(tags.getTagAssignment("tables", TABLE, "sales").getTagValue()).isEqualTo("b");
    assertError(
        () -> tags.getTagAssignment("tables", TABLE, "SALES"),
        ErrorCode.NOT_FOUND,
        "is not assigned");
  }

  @Test
  void testCaseInsensitiveDatabaseNeverMergesKeys() throws Exception {
    // The test databases compare text exactly. MySQL's default collation ignores case: it must not
    // make a create change, or a lookup return, a key that differs in case.
    assumeTrue(SupportedDatabase.selected() == SupportedDatabase.MYSQL_8);
    try (Connection connection = testDatabase.dataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "ALTER TABLE uc_entity_tag_assignments MODIFY tag_key varchar(256)"
              + " COLLATE utf8mb4_0900_ai_ci NOT NULL");
    }
    tags.createTagAssignment(assignment("tables", TABLE, "sales", "b"));

    assertError(
        () -> tags.createTagAssignment(assignment("tables", TABLE, "Sales", "a")),
        ErrorCode.INVALID_ARGUMENT,
        "The database treats tag key 'Sales' as the same key");
    assertError(
        () -> tags.getTagAssignment("tables", TABLE, "Sales"),
        ErrorCode.NOT_FOUND,
        "Tag 'Sales' is not assigned");
    assertThat(storedRows()).extracting(EntityTagAssignmentDAO::getTagKey).containsExactly("sales");
  }

  static Stream<Arguments> invalidTags() {
    String tooLong = "k".repeat(257);
    return Stream.of(
        Arguments.of(null, "v", "tag_key is required."),
        Arguments.of("", "v", "tag_key is required."),
        Arguments.of(tooLong, "v", "Tag key cannot be longer than 256 characters."),
        Arguments.of("a.b", "v", "Tag key 'a.b' cannot contain any of . , - = / :"),
        Arguments.of("a,b", "v", "Tag key 'a,b' cannot contain any of . , - = / :"),
        Arguments.of("a-b", "v", "Tag key 'a-b' cannot contain any of . , - = / :"),
        Arguments.of("a=b", "v", "Tag key 'a=b' cannot contain any of . , - = / :"),
        Arguments.of("a/b", "v", "Tag key 'a/b' cannot contain any of . , - = / :"),
        Arguments.of("a:b", "v", "Tag key 'a:b' cannot contain any of . , - = / :"),
        Arguments.of(" a", "v", "Tag key ' a' cannot start or end with a space."),
        Arguments.of("a ", "v", "Tag key 'a ' cannot start or end with a space."),
        Arguments.of("a\u0000b", "v", "Tag key cannot contain the NUL character"),
        Arguments.of("k", tooLong, "Tag value cannot be longer than 256 characters."),
        Arguments.of("k", " v", "Tag value ' v' cannot start or end with a space."),
        Arguments.of("k", "v ", "Tag value 'v ' cannot start or end with a space."),
        Arguments.of("k", "v\u0000", "Tag value cannot contain the NUL character"));
  }

  @ParameterizedTest
  @MethodSource("invalidTags")
  void testInvalidKeyOrValueIsRejected(String key, String value, String message) {
    assertError(
        () -> tags.createTagAssignment(assignment("tables", TABLE, key, value)),
        ErrorCode.INVALID_ARGUMENT,
        message);
    assertThat(storedRows()).isEmpty();
    if ("k".equals(key)) {
      // A value case: the same rules hold for a value set by an update, which changes nothing.
      tags.createTagAssignment(assignment("tables", TABLE, "k", null));
      assertError(
          () -> tags.updateTagValue("tables", TABLE, "k", value),
          ErrorCode.INVALID_ARGUMENT,
          message);
      assertThat(tags.getTagAssignment("tables", TABLE, "k").getTagValue()).isEmpty();
    }
  }

  @Test
  void testLongestKeyAndValueAndInnerSpacesAreAccepted() {
    String longest = "k".repeat(256);
    tags.createTagAssignment(assignment("tables", TABLE, longest, "v".repeat(256)));
    tags.createTagAssignment(assignment("tables", TABLE, "data owner_é@x", "a b"));

    assertThat(tags.getTagAssignment("tables", TABLE, longest).getTagValue())
        .isEqualTo("v".repeat(256));
    assertThat(tags.getTagAssignment("tables", TABLE, "data owner_é@x").getTagValue())
        .isEqualTo("a b");
  }

  @ParameterizedTest
  @CsvSource({
    "catalogs, missing",
    "schemas, cat.missing",
    "tables, cat.sch.missing",
    "tables, cat.missing.tbl",
    "volumes, cat.sch.missing",
    "columns, cat.sch.tbl.missing",
    "columns, cat.sch.missing.phone",
    // Column names match exactly.
    "columns, cat.sch.tbl.PHONE"
  })
  void testMissingEntityIsNotFound(String type, String name) {
    String message = "Entity not found: " + type + " " + name;
    assertError(
        () -> tags.createTagAssignment(assignment(type, name, "k", null)),
        ErrorCode.NOT_FOUND,
        message);
    assertError(() -> tags.getTagAssignment(type, name, "k"), ErrorCode.NOT_FOUND, message);
    assertError(() -> tags.updateTagValue(type, name, "k", "v"), ErrorCode.NOT_FOUND, message);
    assertError(() -> tags.deleteTagAssignment(type, name, "k"), ErrorCode.NOT_FOUND, message);
    assertError(
        () -> tags.listTagAssignments(type, name, Optional.empty(), Optional.empty()),
        ErrorCode.NOT_FOUND,
        message);
  }

  @ParameterizedTest
  @CsvSource({
    "functions, cat.sch.fn, Unsupported entity_type 'functions'",
    "Tables, cat.sch.tbl, Unsupported entity_type 'Tables'",
    "catalogs, cat.sch, Invalid catalogs entity_name: cat.sch",
    "schemas, cat, Invalid schemas entity_name: cat",
    "tables, cat.sch, Invalid tables entity_name: cat.sch",
    "tables, cat..tbl, Invalid tables entity_name: cat..tbl",
    "columns, cat.sch.tbl, Invalid columns entity_name: cat.sch.tbl",
    "volumes, cat.sch.vol.x, Invalid volumes entity_name: cat.sch.vol.x"
  })
  void testUnsupportedTypeOrMalformedNameIsInvalid(String type, String name, String message) {
    assertError(
        () -> tags.createTagAssignment(assignment(type, name, "k", null)),
        ErrorCode.INVALID_ARGUMENT,
        message);
    assertError(() -> tags.getTagAssignment(type, name, "k"), ErrorCode.INVALID_ARGUMENT, message);
    assertError(
        () -> tags.listTagAssignments(type, name, Optional.empty(), Optional.empty()),
        ErrorCode.INVALID_ARGUMENT,
        message);
  }

  @Test
  void testFiftyTagsPerEntity() {
    insertRows(TagEntityType.TABLES.getValue(), "", "t", 49);
    tags.createTagAssignment(assignment("tables", TABLE, "fiftieth", null));

    assertError(
        () -> tags.createTagAssignment(assignment("tables", TABLE, "one_more", null)),
        ErrorCode.INVALID_ARGUMENT,
        "tables cat.sch.tbl already has 50 tags");
    // A column of the table has a limit of its own.
    tags.createTagAssignment(assignment("columns", COLUMN, "one_more", null));
    assertThat(storedRows()).hasSize(51);
  }

  @Test
  void testThousandColumnTagsPerTable() {
    // 20 columns with 50 tags each; the columns need no rows of their own to count.
    for (int column = 0; column < 20; column++) {
      insertRows(TagEntityType.COLUMNS.getValue(), "c" + column, "t", 50);
    }

    assertError(
        () -> tags.createTagAssignment(assignment("columns", COLUMN, "k", null)),
        ErrorCode.INVALID_ARGUMENT,
        "The table of columns cat.sch.tbl.phone already has 1000 column tags");
    // The table's own tags are not column tags.
    tags.createTagAssignment(assignment("tables", TABLE, "k", null));
    assertThat(storedRows()).hasSize(1001);
  }

  @Test
  void testLimitHoldsUnderAConcurrentCreate() throws Exception {
    insertRows(TagEntityType.TABLES.getValue(), "", "t", 49);
    // The held write takes the table's lock, as a create does, and adds the 50th tag. The create
    // waits for it, then counts that tag.
    assertError(
        () ->
            testDatabase.runBlockedByHeldWrite(
                session -> {
                  RepositoryUtils.getForUpdate(session, TableInfoDAO.class, tableId);
                  session.persist(row(TagEntityType.TABLES.getValue(), "", "fiftieth"));
                },
                inRequest(
                    () -> tags.createTagAssignment(assignment("tables", TABLE, "one_more", null)))),
        ErrorCode.INVALID_ARGUMENT,
        "already has 50 tags");
    assertThat(storedRows()).hasSize(50);
  }

  @Test
  void testDuplicateKeyUnderAConcurrentCreateIsAlreadyExists() throws Exception {
    assertError(
        () ->
            testDatabase.runBlockedByHeldWrite(
                session -> {
                  RepositoryUtils.getForUpdate(session, TableInfoDAO.class, tableId);
                  session.persist(row(TagEntityType.COLUMNS.getValue(), "phone", "pii"));
                },
                inRequest(
                    () -> tags.createTagAssignment(assignment("columns", COLUMN, "pii", "x")))),
        ErrorCode.ALREADY_EXISTS,
        "Tag 'pii' is already assigned to columns cat.sch.tbl.phone.");
    assertThat(storedRows()).hasSize(1);
  }

  @Test
  void testListPagesByKey() {
    for (String key : List.of("d", "b", "a", "c")) {
      tags.createTagAssignment(assignment("tables", TABLE, key, null));
    }

    ListEntityTagAssignmentsResponse first =
        tags.listTagAssignments("tables", TABLE, Optional.of(2), Optional.empty());
    ListEntityTagAssignmentsResponse second =
        tags.listTagAssignments(
            "tables", TABLE, Optional.of(2), Optional.of(first.getNextPageToken()));
    // A full last page still carries a token; the page after it is empty and has none.
    ListEntityTagAssignmentsResponse third =
        tags.listTagAssignments(
            "tables", TABLE, Optional.of(2), Optional.of(second.getNextPageToken()));
    assertThat(first.getTagAssignments())
        .extracting(EntityTagAssignment::getTagKey)
        .containsExactly("a", "b");
    assertThat(second.getTagAssignments())
        .extracting(EntityTagAssignment::getTagKey)
        .containsExactly("c", "d");
    assertThat(third.getTagAssignments()).isEmpty();
    assertThat(third.getNextPageToken()).isNull();
    // 0 uses the server's page length.
    assertThat(
            tags.listTagAssignments("tables", TABLE, Optional.of(0), Optional.empty())
                .getTagAssignments())
        .hasSize(4);
    assertError(
        () -> tags.listTagAssignments("tables", TABLE, Optional.of(-1), Optional.empty()),
        ErrorCode.INVALID_ARGUMENT,
        "maxResults must be greater than or equal to 0");
  }

  private static EntityTagAssignment assignment(
      String type, String name, String key, String value) {
    return new EntityTagAssignment().entityType(type).entityName(name).tagKey(key).tagValue(value);
  }

  private UUID expectedEntityId(TagEntityType type) {
    return switch (type) {
      case CATALOGS -> catalogId;
      case SCHEMAS -> schemaId;
      case TABLES, COLUMNS -> tableId;
      case VOLUMES -> volumeId;
    };
  }

  private ColumnInfoDAO column(String name) {
    return ColumnInfoDAO.builder()
        .id(UUID.randomUUID())
        .name(name)
        .table(table)
        .ordinalPosition((short) 0)
        .typeText("string")
        .typeJson("{\"name\":\"" + name + "\",\"type\":\"string\",\"nullable\":true}")
        .typeName("STRING")
        .nullable(true)
        .build();
  }

  /** A tag row on the test table (or one of its columns) with key {@code key}. */
  private EntityTagAssignmentDAO row(String entityType, String columnName, String key) {
    return EntityTagAssignmentDAO.builder()
        .entityId(tableId)
        .entityType(entityType)
        .columnName(columnName)
        .tagKey(key)
        .tagValue("")
        .updatedAt(new Date())
        .build();
  }

  /** Inserts {@code count} tag rows keyed {@code prefix0}, {@code prefix1}... in one write. */
  private void insertRows(String entityType, String columnName, String prefix, int count) {
    inTransaction(
        session -> {
          for (int i = 0; i < count; i++) {
            session.persist(row(entityType, columnName, prefix + i));
          }
        });
  }

  private List<EntityTagAssignmentDAO> storedRows() {
    try (Session session = testDatabase.sessionFactory().openSession()) {
      return session
          .createSelectionQuery("FROM EntityTagAssignmentDAO", EntityTagAssignmentDAO.class)
          .getResultList();
    }
  }

  private void inTransaction(Consumer<Session> work) {
    TransactionManager.executeWithTransaction(
        testDatabase.sessionFactory(),
        session -> {
          work.accept(session);
          return null;
        },
        "Failed to set up tag assignment test",
        /* readOnly= */ false);
  }

  /** {@code operation} with a request context of its own, for another thread. */
  private static <T> Callable<T> inRequest(Callable<T> operation) {
    return () -> {
      try (SafeCloseable ignored =
          ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
        return operation.call();
      }
    };
  }

  private static void assertError(ThrowingCallable call, ErrorCode code, String message) {
    assertThatThrownBy(call)
        .isInstanceOfSatisfying(
            BaseException.class, e -> assertThat(e.getErrorCode()).isEqualTo(code))
        .hasMessageContaining(message);
  }
}
