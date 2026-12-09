package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.delta.model.DeltaAddCommitUpdate;
import io.unitycatalog.server.delta.model.DeltaAssertTableUUID;
import io.unitycatalog.server.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.server.delta.model.DeltaDomainMetadataUpdates;
import io.unitycatalog.server.delta.model.DeltaProtocol;
import io.unitycatalog.server.delta.model.DeltaRowTrackingDomainMetadata;
import io.unitycatalog.server.delta.model.DeltaSetDomainMetadataUpdate;
import io.unitycatalog.server.delta.model.DeltaUpdateTableRequest;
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
import io.unitycatalog.server.service.delta.DeltaConsts.TableFeature;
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
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class DeltaCommitRepositoryTest {

  @TempDir Path tempDir;
  @TempDatabase private TestDatabase testDatabase;

  @Test
  public void metadataCommitKeepsServerDerivedPropertiesOfDeltaRestTable() {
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
    configuration.put("delta.enableRowTracking", "true");
    configuration.put("custom.dropped", "x");
    seedDeltaRestTable(sessionFactory, tableId, tableUri, configuration);

    TableRepository tables = repositories.getTableRepository();
    try (SafeCloseable ignored =
        ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push()) {
      tables.updateTableForDelta("c", "s", "t", rowTrackingDataCommit(tableId, 1L));
      Map<String, String> before = properties(tables);

      // What Delta's UC commit client sends: the Delta configuration, which never carries the
      // protocol, feature or bookkeeping keys.
      Map<String, String> newConfiguration = new HashMap<>(configuration);
      newConfiguration.remove("custom.dropped");
      newConfiguration.put("delta.logRetentionDuration", "interval 60 days");
      repositories
          .getDeltaCommitRepository()
          .postCommit(
              new DeltaCommit()
                  .tableId(tableId.toString())
                  .tableUri(tableUri)
                  .commitInfo(commitInfo(2L))
                  .metadata(
                      new DeltaMetadata()
                          .properties(
                              new DeltaCommitMetadataProperties().properties(newConfiguration))));

      Map<String, String> expected = new HashMap<>(before);
      expected.remove("custom.dropped");
      expected.put("delta.logRetentionDuration", "interval 60 days");
      expected.put(TableProperties.LAST_UPDATE_VERSION, "2");
      expected.put(
          TableProperties.LAST_COMMIT_TIMESTAMP, String.valueOf(commitInfo(2L).getTimestamp()));
      assertThat(properties(tables)).isEqualTo(expected);
      assertThat(tables.loadTableForDelta("c", "s", "t").getMetadata().getLastCommitVersion())
          .isEqualTo(2L);

      tables.updateTableForDelta("c", "s", "t", rowTrackingDataCommit(tableId, 3L));
      assertThat(properties(tables))
          .containsEntry(TableProperties.ROW_TRACKING_ROW_ID_HIGH_WATER_MARK, "12");

      repositories
          .getDeltaCommitRepository()
          .postCommit(
              new DeltaCommit()
                  .tableId(tableId.toString())
                  .tableUri(tableUri)
                  .commitInfo(commitInfo(4L))
                  .metadata(new DeltaMetadata().description("commented")));
      assertThat(properties(tables)).containsEntry(TableProperties.LAST_UPDATE_VERSION, "4");
    }
  }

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
              .commitInfo(commitInfo(1L))
              .metadata(
                  new DeltaMetadata()
                      .description("commented")
                      .properties(new DeltaCommitMetadataProperties().properties(null)));

      assertThatThrownBy(() -> repositories.getDeltaCommitRepository().postCommit(commit))
          .isInstanceOf(BaseException.class)
          .hasFieldOrPropertyWithValue("errorCode", ErrorCode.INVALID_ARGUMENT);
      assertThat(properties(tables)).isEqualTo(before);
    }
  }

  private static void seedDeltaRestTable(
      SessionFactory sessionFactory,
      UUID tableId,
      String tableUri,
      Map<String, String> configuration) {
    List<String> writerFeatures = new ArrayList<>(UcManagedDeltaContract.REQUIRED_WRITER_FEATURES);
    writerFeatures.add(TableFeature.ROW_TRACKING.specName());
    Map<String, String> stored =
        DeltaPropertyMapper.buildStoredProperties(
            new DeltaCreateTableRequest()
                .protocol(
                    new DeltaProtocol()
                        .minReaderVersion(UcManagedDeltaContract.REQUIRED_MIN_READER_VERSION)
                        .minWriterVersion(UcManagedDeltaContract.REQUIRED_MIN_WRITER_VERSION)
                        .readerFeatures(UcManagedDeltaContract.REQUIRED_READER_FEATURES)
                        .writerFeatures(writerFeatures))
                .domainMetadata(
                    new DeltaDomainMetadataUpdates()
                        .deltaRowTracking(
                            new DeltaRowTrackingDomainMetadata().rowIdHighWaterMark(9L)))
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

  private static DeltaCommitInfo commitInfo(long version) {
    return new DeltaCommitInfo()
        .version(version)
        .timestamp(1000L + version)
        .fileName(
            String.format(
                "%020d.%s.json", version, UUID.nameUUIDFromBytes(new byte[] {(byte) version})))
        .fileSize(10L)
        .fileModificationTimestamp(1000L + version);
  }

  /** A data commit as Delta sends it for a row-tracking table: add-commit plus the row id HWM. */
  private static DeltaUpdateTableRequest rowTrackingDataCommit(UUID tableId, long version) {
    DeltaCommitInfo info = commitInfo(version);
    return new DeltaUpdateTableRequest()
        .addRequirementsItem(new DeltaAssertTableUUID().uuid(tableId).type("assert-table-uuid"))
        .addUpdatesItem(
            new DeltaAddCommitUpdate()
                .commit(
                    new io.unitycatalog.server.delta.model.DeltaCommit()
                        .version(info.getVersion())
                        .timestamp(info.getTimestamp())
                        .fileName(info.getFileName())
                        .fileSize(info.getFileSize())
                        .fileModificationTimestamp(info.getFileModificationTimestamp()))
                .action("add-commit"))
        .addUpdatesItem(
            new DeltaSetDomainMetadataUpdate()
                .updates(
                    new DeltaDomainMetadataUpdates()
                        .deltaRowTracking(
                            new DeltaRowTrackingDomainMetadata().rowIdHighWaterMark(9L + version)))
                .action("set-domain-metadata"));
  }
}
