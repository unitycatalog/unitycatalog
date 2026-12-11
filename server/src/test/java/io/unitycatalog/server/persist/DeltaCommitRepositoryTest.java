package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.server.delta.model.DeltaProtocol;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.DeltaCommit;
import io.unitycatalog.server.model.DeltaCommitInfo;
import io.unitycatalog.server.model.DeltaCommitMetadataProperties;
import io.unitycatalog.server.model.DeltaMetadata;
import io.unitycatalog.server.persist.dao.CatalogInfoDAO;
import io.unitycatalog.server.persist.dao.PropertyDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.persist.utils.TransactionManager;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.service.delta.DeltaPropertyMapper;
import io.unitycatalog.server.service.delta.UcManagedDeltaContract;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.Constants;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class DeltaCommitRepositoryTest {

  @TempDir Path tempDir;
  @TempDatabase private TestDatabase testDatabase;

  /**
   * Generated clients drop a null field, so only a hand-written request can send a properties
   * object without its map.
   */
  @Test
  public void metadataCommitWithNullPropertiesMapIsRejected() {
    SessionFactory sessionFactory = testDatabase.sessionFactory();
    Properties serverProperties = new Properties();
    serverProperties.setProperty("server.env", "test");
    Repositories repositories =
        new Repositories(sessionFactory, new ServerProperties(serverProperties));
    UUID tableId = UUID.randomUUID();
    String tableUri = NormalizedURL.from(tempDir.resolve("t").toUri()).toString();
    Map<String, String> configuration =
        new HashMap<>(UcManagedDeltaContract.REQUIRED_FIXED_PROPERTIES);
    configuration.put(TableProperties.UC_TABLE_ID, tableId.toString());
    seedDeltaRestTable(sessionFactory, tableId, tableUri, configuration);

    TableRepository tables = repositories.getTableRepository();
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      Map<String, String> before = properties(tables);
      DeltaCommit commit =
          new DeltaCommit()
              .tableId(tableId.toString())
              .tableUri(tableUri)
              .commitInfo(
                  new DeltaCommitInfo()
                      .version(1L)
                      .timestamp(1001L)
                      .fileName(String.format("%020d.%s.json", 1L, UUID.randomUUID()))
                      .fileSize(10L)
                      .fileModificationTimestamp(1001L))
              .metadata(
                  new DeltaMetadata()
                      .description("commented")
                      .properties(new DeltaCommitMetadataProperties().properties(null)));

      assertThatThrownBy(() -> repositories.getDeltaCommitRepository().postCommit(commit))
          .isInstanceOf(BaseException.class)
          .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INVALID_ARGUMENT)
          .hasMessageContaining(TableProperties.UC_TABLE_ID);
      assertThat(properties(tables)).isEqualTo(before);
    }
  }

  private static void seedDeltaRestTable(
      SessionFactory sessionFactory,
      UUID tableId,
      String tableUri,
      Map<String, String> configuration) {
    Map<String, String> stored =
        DeltaPropertyMapper.buildStoredProperties(
            new DeltaCreateTableRequest()
                .protocol(
                    new DeltaProtocol()
                        .minReaderVersion(UcManagedDeltaContract.REQUIRED_MIN_READER_VERSION)
                        .minWriterVersion(UcManagedDeltaContract.REQUIRED_MIN_WRITER_VERSION)
                        .readerFeatures(UcManagedDeltaContract.REQUIRED_READER_FEATURES)
                        .writerFeatures(UcManagedDeltaContract.REQUIRED_WRITER_FEATURES))
                .lastCommitTimestampMs(1L)
                .properties(configuration));
    UUID catalogId = UUID.randomUUID();
    UUID schemaId = UUID.randomUUID();
    TransactionManager.executeWithTransaction(
        sessionFactory,
        session -> {
          session.persist(
              CatalogInfoDAO.builder().id(catalogId).name("c").createdAt(new Date()).build());
          session.persist(
              SchemaInfoDAO.builder()
                  .id(schemaId)
                  .catalogId(catalogId)
                  .name("s")
                  .createdAt(new Date())
                  .build());
          session.persist(
              TableInfoDAO.builder()
                  .id(tableId)
                  .schemaId(schemaId)
                  .name("t")
                  .type("MANAGED")
                  .dataSourceFormat("DELTA")
                  .url(tableUri)
                  .createdAt(new Date())
                  .columns(new ArrayList<>())
                  .build());
          PropertyDAO.from(stored, tableId, Constants.TABLE).forEach(session::persist);
          return null;
        },
        "Failed to seed table",
        /* readOnly= */ false);
  }

  private static Map<String, String> properties(TableRepository tables) {
    return tables.loadTableForDelta("c", "s", "t").getMetadata().getProperties();
  }
}
