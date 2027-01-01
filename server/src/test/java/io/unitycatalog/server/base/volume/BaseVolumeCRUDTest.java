package io.unitycatalog.server.base.volume;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.COMMON_ENTITY_NAME;
import static io.unitycatalog.server.utils.TestUtils.LONG_COMMENT;
import static io.unitycatalog.server.utils.TestUtils.MULTI_BYTE_LONG_COMMENT;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NEW_COMMENT;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NEW_NAME;
import static io.unitycatalog.server.utils.TestUtils.VOLUME_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.VOLUME_NAME;
import static io.unitycatalog.server.utils.TestUtils.VOLUME_NEW_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.VOLUME_NEW_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.CreateVolumeRequestContent;
import io.unitycatalog.client.model.UpdateSchema;
import io.unitycatalog.client.model.UpdateVolumeRequestContent;
import io.unitycatalog.client.model.VolumeInfo;
import io.unitycatalog.client.model.VolumeType;
import io.unitycatalog.server.cleanup.StorageCleanupTestSupport;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.persist.dao.VolumeInfoDAO;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.TestUtils;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import org.junit.jupiter.api.Test;

public abstract class BaseVolumeCRUDTest extends BaseVolumeCRUDTestEnv {
  @Test
  public void testCreateVolumeWithoutParentSchema() {
    String missingSchema = "missing_schema";
    CreateVolumeRequestContent request =
        new CreateVolumeRequestContent()
            .name(VOLUME_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(missingSchema)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation("/tmp/volume1");

    TestUtils.assertApiException(
        () -> volumeOperations.createVolume(request),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found: " + CATALOG_NAME + "." + missingSchema);
  }

  protected void assertVolume(
      VolumeInfo volumeInfo,
      CreateVolumeRequestContent createVolumeRequest,
      String volumeFullName) {
    assertThat(volumeInfo.getName()).isEqualTo(createVolumeRequest.getName());
    assertThat(volumeInfo.getCatalogName()).isEqualTo(createVolumeRequest.getCatalogName());
    assertThat(volumeInfo.getSchemaName()).isEqualTo(createVolumeRequest.getSchemaName());
    assertThat(volumeInfo.getVolumeType()).isEqualTo(createVolumeRequest.getVolumeType());
    assertThat(volumeInfo.getStorageLocation())
        .isEqualTo(NormalizedURL.normalize(createVolumeRequest.getStorageLocation()));
    assertThat(volumeInfo.getFullName()).isEqualTo(volumeFullName);
    assertThat(volumeInfo.getCreatedAt()).isNotNull();
  }

  @Test
  public void testVolumeCRUD() throws Exception {
    // Create a volume
    System.out.println("Testing create volume..");
    CreateVolumeRequestContent createVolumeRequest =
        new CreateVolumeRequestContent()
            .name(VOLUME_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation("/tmp/volume1");
    VolumeInfo volumeInfo = volumeOperations.createVolume(createVolumeRequest);
    assertVolume(volumeInfo, createVolumeRequest, VOLUME_FULL_NAME);

    // Create another volume to test pagination
    CreateVolumeRequestContent createVolumeRequest2 =
        new CreateVolumeRequestContent()
            .name(COMMON_ENTITY_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation("/tmp/volume2");
    VolumeInfo volumeInfo2 = volumeOperations.createVolume(createVolumeRequest2);
    assertVolume(
        volumeInfo2,
        createVolumeRequest2,
        CATALOG_NAME + '.' + SCHEMA_NAME + '.' + COMMON_ENTITY_NAME);

    // List volumes
    System.out.println("Testing list volumes..");
    Iterable<VolumeInfo> volumeInfos =
        volumeOperations.listVolumes(CATALOG_NAME, SCHEMA_NAME, Optional.empty());
    assertThat(volumeInfos).contains(volumeInfo);

    // List volumes with page token
    System.out.println("Testing list volumes with page token..");
    volumeInfos = volumeOperations.listVolumes(CATALOG_NAME, SCHEMA_NAME, Optional.of(VOLUME_NAME));
    assertThat(volumeInfos).doesNotContain(volumeInfo);
    assertThat(volumeInfos).contains(volumeInfo2);

    // Get volume
    System.out.println("Testing get volume..");
    VolumeInfo retrievedVolumeInfo = volumeOperations.getVolume(VOLUME_FULL_NAME);
    assertThat(retrievedVolumeInfo).isEqualTo(volumeInfo);

    // Calling update volume with nothing to update should not change anything
    System.out.println("Testing updating volume with nothing to update..");
    UpdateVolumeRequestContent emptyUpdateVolumeRequest = new UpdateVolumeRequestContent();
    volumeOperations.updateVolume(VOLUME_FULL_NAME, emptyUpdateVolumeRequest);
    VolumeInfo retrievedVolumeInfo2 = volumeOperations.getVolume(VOLUME_FULL_NAME);
    assertThat(retrievedVolumeInfo2).isEqualTo(volumeInfo);

    // A name with too few or too many parts is rejected and doesn't touch the volume
    for (String badName : new String[] {SCHEMA_FULL_NAME, VOLUME_FULL_NAME + ".extra"}) {
      TestUtils.assertApiException(
          () ->
              volumeOperations.updateVolume(
                  badName, new UpdateVolumeRequestContent().comment("changed")),
          ErrorCode.INVALID_ARGUMENT,
          "Invalid volume name");
    }
    assertThat(volumeOperations.getVolume(VOLUME_FULL_NAME)).isEqualTo(volumeInfo);

    // Update volume name without updating comment
    System.out.println("Testing update volume: changing name..");
    UpdateVolumeRequestContent updateVolumeRequest =
        new UpdateVolumeRequestContent().newName(VOLUME_NEW_NAME);
    VolumeInfo updatedVolumeInfo =
        volumeOperations.updateVolume(VOLUME_FULL_NAME, updateVolumeRequest);
    assertThat(updatedVolumeInfo.getName()).isEqualTo(updateVolumeRequest.getNewName());
    assertThat(updatedVolumeInfo.getComment()).isEqualTo(updateVolumeRequest.getComment());
    assertThat(updatedVolumeInfo.getFullName()).isEqualTo(VOLUME_NEW_FULL_NAME);
    assertThat(updatedVolumeInfo.getUpdatedAt()).isNotNull();

    // Update volume comment without updating name
    System.out.println("Testing update volume: changing comment..");
    UpdateVolumeRequestContent updateVolumeRequest2 =
        new UpdateVolumeRequestContent().comment(LONG_COMMENT);
    VolumeInfo updatedVolumeInfo2 =
        volumeOperations.updateVolume(VOLUME_NEW_FULL_NAME, updateVolumeRequest2);
    assertThat(updatedVolumeInfo2.getName()).isEqualTo(VOLUME_NEW_NAME);
    assertThat(updatedVolumeInfo2.getComment()).isEqualTo(LONG_COMMENT);
    assertThat(volumeOperations.getVolume(VOLUME_NEW_FULL_NAME).getComment())
        .isEqualTo(LONG_COMMENT);
    // The API allows 65536 characters.
    String longestComment = MULTI_BYTE_LONG_COMMENT;
    assertThat(
            volumeOperations
                .updateVolume(
                    VOLUME_NEW_FULL_NAME, new UpdateVolumeRequestContent().comment(longestComment))
                .getComment())
        .isEqualTo(longestComment);
    assertThat(volumeOperations.getVolume(VOLUME_NEW_FULL_NAME).getComment())
        .isEqualTo(longestComment);
    assertThat(updatedVolumeInfo2.getFullName()).isEqualTo(VOLUME_NEW_FULL_NAME);
    assertThat(updatedVolumeInfo2.getUpdatedAt()).isNotNull();

    // Delete volume
    System.out.println("Testing delete volume..");
    volumeOperations.deleteVolume(VOLUME_NEW_FULL_NAME);
    assertThat(volumeOperations.listVolumes(CATALOG_NAME, SCHEMA_NAME, Optional.empty()))
        .doesNotContain(volumeInfo);

    // Testing Managed Volume
    System.out.println("Creating managed volume..");

    SessionFactory sessionFactory = hibernateConfigurator.getSessionFactory();

    try (Session session = sessionFactory.openSession()) {
      session.beginTransaction();
      VolumeInfoDAO managedVolume =
          VolumeInfoDAO.builder()
              .volumeType(VolumeType.MANAGED.getValue())
              .storageLocation("/tmp/managed_volume")
              .name(VOLUME_NAME)
              .createdAt(new Date())
              .updatedAt(new Date())
              .id(UUID.randomUUID())
              .schemaId(UUID.fromString(schemaId))
              .build();
      session.persist(managedVolume);
      session.getTransaction().commit();
    }

    VolumeInfo managedVolumeInfo = volumeOperations.getVolume(VOLUME_FULL_NAME);
    assertThat(managedVolumeInfo.getVolumeType()).isEqualTo(VolumeType.MANAGED);
    assertThat(managedVolumeInfo.getStorageLocation()).isEqualTo("file:///tmp/managed_volume");
    assertThat(managedVolumeInfo.getFullName()).isEqualTo(VOLUME_FULL_NAME);
    assertThat(managedVolumeInfo.getName()).isEqualTo(VOLUME_NAME);
    assertThat(managedVolumeInfo.getCatalogName()).isEqualTo(CATALOG_NAME);
    assertThat(managedVolumeInfo.getSchemaName()).isEqualTo(SCHEMA_NAME);
    assertThat(managedVolumeInfo.getCreatedAt()).isNotNull();
    assertThat(managedVolumeInfo.getUpdatedAt()).isNotNull();

    // List volumes
    System.out.println("Testing list managed volumes..");
    Iterable<VolumeInfo> volumeInfosManaged =
        volumeOperations.listVolumes(CATALOG_NAME, SCHEMA_NAME, Optional.empty());
    assertThat(volumeInfosManaged).hasSize(2).contains(managedVolumeInfo);

    // List volumes with page token
    System.out.println("Testing list managed volumes with page token..");
    Iterable<VolumeInfo> volumeInfosManaged2 =
        volumeOperations.listVolumes(CATALOG_NAME, SCHEMA_NAME, Optional.of(VOLUME_NAME));
    assertThat(volumeInfosManaged2).hasSize(1).contains(volumeInfo2);

    // Delete the volume created to test pagination
    volumeOperations.deleteVolume(CATALOG_NAME + '.' + SCHEMA_NAME + '.' + COMMON_ENTITY_NAME);
    assertThat(volumeOperations.listVolumes(CATALOG_NAME, SCHEMA_NAME, Optional.empty()))
        .doesNotContain(volumeInfo2);

    // NOW Update the schema name
    schemaOperations.updateSchema(
        SCHEMA_FULL_NAME, new UpdateSchema().newName(SCHEMA_NEW_NAME).comment(SCHEMA_NEW_COMMENT));
    // get volume
    VolumeInfo volumePostSchemaNameChange =
        volumeOperations.getVolume(CATALOG_NAME + "." + SCHEMA_NEW_NAME + "." + VOLUME_NAME);
    assertThat(managedVolumeInfo.getVolumeId()).isEqualTo(volumePostSchemaNameChange.getVolumeId());

    // test delete parent schema when volume exists
    assertThatThrownBy(
            () ->
                schemaOperations.deleteSchema(
                    CATALOG_NAME + "." + SCHEMA_NEW_NAME, Optional.of(false)))
        .isInstanceOf(Exception.class);

    // test force delete parent schema when volume exists
    schemaOperations.deleteSchema(CATALOG_NAME + "." + SCHEMA_NEW_NAME, Optional.of(true));
    // both schema and volume should be deleted
    assertThatThrownBy(
            () ->
                volumeOperations.getVolume(
                    CATALOG_NAME + "." + SCHEMA_NEW_NAME + "." + VOLUME_NAME))
        .isInstanceOf(Exception.class);
    assertThatThrownBy(() -> schemaOperations.getSchema(CATALOG_NAME + "." + SCHEMA_NEW_NAME))
        .isInstanceOf(Exception.class);

    // Updates and drops that race a concurrent write, each in its own schema.
    for (VolumeType type : List.of(VolumeType.EXTERNAL, VolumeType.MANAGED)) {
      assertDropLosesToARenameThenWaitsBehindACommentEdit(type);
    }
    assertRenameKeepsAConcurrentCommentEdit();
    assertUpdateRacingARenameIsNotFound();
    assertRenameChecksDuplicateInOwnSchemaAfterNameReuse();
    assertRenameChecksDuplicateCommittedWhileWaiting();
    assertCreateRacingASchemaDeleteFindsNoSchema();
    assertCreateRacingASchemaRenameFindsNoSchema();
    assertUpdateStampsAuditFields();
  }

  /**
   * A drop that waits for a concurrent rename must not delete the renamed volume or queue its
   * storage for cleanup. The same drop, behind an unrelated edit, succeeds and queues cleanup only
   * for a managed volume.
   */
  private void assertDropLosesToARenameThenWaitsBehindACommentEdit(VolumeType type)
      throws Exception {
    String schema = "drop_" + type.getValue().toLowerCase();
    UUID schemaId = createRaceSchema(schema);
    UUID id =
        type == VolumeType.EXTERNAL
            ? UUID.fromString(createExternalVolume(schema, "drop_race").getVolumeId())
            : insertManagedVolume(schemaId, "drop_race");
    String original = CATALOG_NAME + "." + schema + ".drop_race";
    String renamed = CATALOG_NAME + "." + schema + ".drop_renamed";
    AtomicBoolean waited = new AtomicBoolean();

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, VolumeInfoDAO.class, id, "name", "drop_renamed"),
                () -> waited.set(true),
                () -> {
                  volumeOperations.deleteVolume(original);
                  return null;
                }),
        ErrorCode.NOT_FOUND,
        "Volume not found");
    assertThat(waited).isTrue();

    assertThat(volumeOperations.getVolume(renamed).getVolumeId()).isEqualTo(id.toString());
    // A refused drop queues no cleanup of the live volume's storage.
    assertThat(StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id))
        .isNull();

    runBlockedByHeldWrite(
        held -> setColumn(held, VolumeInfoDAO.class, id, "comment", "held comment"),
        () -> {
          volumeOperations.deleteVolume(renamed);
          return null;
        });

    assertThatThrownBy(() -> volumeOperations.getVolume(renamed)).isInstanceOf(Exception.class);
    // Only a managed volume owns storage that the drop must queue for cleanup.
    assertThat(StorageCleanupTestSupport.findTask(hibernateConfigurator.getSessionFactory(), id))
        .satisfies(task -> assertThat(task != null).isEqualTo(type == VolumeType.MANAGED));
  }

  /** A rename that waits for a concurrent edit of another column keeps that edit. */
  private void assertRenameKeepsAConcurrentCommentEdit() throws Exception {
    String schema = "edit_race";
    createRaceSchema(schema);
    UUID id = UUID.fromString(createExternalVolume(schema, "edit_race").getVolumeId());

    runBlockedByHeldWrite(
        held -> setColumn(held, VolumeInfoDAO.class, id, "comment", "held comment"),
        () ->
            volumeOperations.updateVolume(
                CATALOG_NAME + "." + schema + ".edit_race",
                new UpdateVolumeRequestContent().newName("edited")));

    VolumeInfo renamed = volumeOperations.getVolume(CATALOG_NAME + "." + schema + ".edited");
    assertThat(renamed.getVolumeId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isEqualTo("held comment");
  }

  /** An update that waits for a concurrent rename of the volume misses it and changes nothing. */
  private void assertUpdateRacingARenameIsNotFound() throws Exception {
    String schema = "update_race";
    createRaceSchema(schema);
    VolumeInfo volume = createExternalVolume(schema, "update_race");
    UUID id = UUID.fromString(volume.getVolumeId());
    AtomicBoolean waited = new AtomicBoolean();

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, VolumeInfoDAO.class, id, "name", "update_race_renamed"),
                () -> waited.set(true),
                () ->
                    volumeOperations.updateVolume(
                        CATALOG_NAME + "." + schema + ".update_race",
                        new UpdateVolumeRequestContent().comment("lost"))),
        ErrorCode.NOT_FOUND,
        "Volume not found");
    assertThat(waited).isTrue();

    VolumeInfo renamed =
        volumeOperations.getVolume(CATALOG_NAME + "." + schema + ".update_race_renamed");
    assertThat(renamed.getVolumeId()).isEqualTo(id.toString());
    assertThat(renamed.getComment()).isEqualTo(volume.getComment());
  }

  /**
   * A rename that waits while its schema is renamed and another schema takes the old name checks
   * for a duplicate in its own schema, not in the schema that now has the old name.
   */
  private void assertRenameChecksDuplicateInOwnSchemaAfterNameReuse() throws Exception {
    String schema = "swap_schema";
    UUID ownSchemaId = createRaceSchema(schema);
    UUID id = UUID.fromString(createExternalVolume(schema, "swap_src").getVolumeId());
    createExternalVolume(schema, "swap_dst");
    UUID catalogId = UUID.fromString(catalogOperations.getCatalog(CATALOG_NAME).getId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  setColumn(held, VolumeInfoDAO.class, id, "comment", "held comment");
                  setColumn(held, SchemaInfoDAO.class, ownSchemaId, "name", "swap_schema_renamed");
                  held.persist(
                      SchemaInfoDAO.builder()
                          .id(UUID.randomUUID())
                          .name(schema)
                          .catalogId(catalogId)
                          .createdAt(new Date())
                          .build());
                },
                () ->
                    volumeOperations.updateVolume(
                        CATALOG_NAME + "." + schema + ".swap_src",
                        new UpdateVolumeRequestContent().newName("swap_dst"))),
        ErrorCode.RESOURCE_ALREADY_EXISTS,
        "Volume already exists");

    assertThat(
            volumeOperations
                .getVolume(CATALOG_NAME + ".swap_schema_renamed.swap_src")
                .getVolumeId())
        .isEqualTo(id.toString());
  }

  /** A rename that waits for the volume's lock still refuses a name committed during the wait. */
  private void assertRenameChecksDuplicateCommittedWhileWaiting() throws Exception {
    String schema = "dup_schema";
    UUID schemaId = createRaceSchema(schema);
    UUID id = UUID.fromString(createExternalVolume(schema, "dup_src").getVolumeId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, VolumeInfoDAO.class, id, "comment", "held comment"),
                () -> insertManagedVolume(schemaId, "dup_dst"),
                () ->
                    volumeOperations.updateVolume(
                        CATALOG_NAME + "." + schema + ".dup_src",
                        new UpdateVolumeRequestContent().newName("dup_dst"))),
        ErrorCode.RESOURCE_ALREADY_EXISTS,
        "Volume already exists");
  }

  /** An update replaces the stored updated_at and updated_by, which a test seeds stale. */
  private void assertUpdateStampsAuditFields() throws Exception {
    String schema = "audit";
    createRaceSchema(schema);
    UUID id = UUID.fromString(createExternalVolume(schema, "audit").getVolumeId());
    hibernateConfigurator
        .getSessionFactory()
        .inTransaction(
            session -> {
              setColumn(session, VolumeInfoDAO.class, id, "updatedAt", new Date(1000L));
              setColumn(session, VolumeInfoDAO.class, id, "updatedBy", "stale-user");
            });
    String fullName = CATALOG_NAME + "." + schema + ".audit";

    VolumeInfo response =
        volumeOperations.updateVolume(fullName, new UpdateVolumeRequestContent().comment("c"));

    assertThat(response.getUpdatedAt()).isGreaterThan(1000L);
    assertThat(response.getUpdatedBy()).isNotEqualTo("stale-user");
    VolumeInfo loaded = volumeOperations.getVolume(fullName);
    assertThat(loaded.getUpdatedAt()).isGreaterThan(1000L);
    assertThat(loaded.getUpdatedBy()).isNotEqualTo("stale-user");
  }

  /** Creates the schema {@code schema} in the test catalog and returns its id. */
  private UUID createRaceSchema(String schema) throws ApiException {
    return UUID.fromString(
        schemaOperations
            .createSchema(new CreateSchema().name(schema).catalogName(CATALOG_NAME))
            .getSchemaId());
  }

  /** A volume create that waits for a delete of its schema finds no schema and leaves no orphan. */
  private void assertCreateRacingASchemaDeleteFindsNoSchema() throws Exception {
    String schema = "create_race";
    UUID id = createRaceSchema(schema);

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> deleteRow(held, SchemaInfoDAO.class, id),
                () -> createExternalVolume(schema, "orphan")),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");

    assertThat(countChildren(VolumeInfoDAO.class, "schemaId", id)).isZero();
  }

  /** A volume create that waits for a rename of its schema finds no schema and leaves no orphan. */
  private void assertCreateRacingASchemaRenameFindsNoSchema() throws Exception {
    String schema = "create_rename_race";
    UUID id = createRaceSchema(schema);

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> setColumn(held, SchemaInfoDAO.class, id, "name", "create_renamed"),
                () -> createExternalVolume(schema, "orphan")),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");

    assertThat(countChildren(VolumeInfoDAO.class, "schemaId", id)).isZero();
  }

  /** Inserts a managed volume row; creating one through the API needs managed storage. */
  private UUID insertManagedVolume(UUID schemaId, String name) {
    UUID id = UUID.randomUUID();
    try (Session session = hibernateConfigurator.getSessionFactory().openSession()) {
      session.beginTransaction();
      session.persist(
          VolumeInfoDAO.builder()
              .volumeType(VolumeType.MANAGED.getValue())
              .storageLocation("/tmp/" + name)
              .name(name)
              .createdAt(new Date())
              .updatedAt(new Date())
              .id(id)
              .schemaId(schemaId)
              .build());
      session.getTransaction().commit();
    }
    return id;
  }

  private VolumeInfo createExternalVolume(String schema, String name) throws ApiException {
    return volumeOperations.createVolume(
        new CreateVolumeRequestContent()
            .name(name)
            .catalogName(CATALOG_NAME)
            .schemaName(schema)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation("/tmp/" + name));
  }

  /** Renaming a volume to its current name changes nothing, as for tables. */
  @Test
  public void testRenameVolumeToItsCurrentName() throws ApiException {
    volumeOperations.createVolume(
        new CreateVolumeRequestContent()
            .name(VOLUME_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .volumeType(VolumeType.EXTERNAL)
            .storageLocation("/tmp/volume1"));
    VolumeInfo before = volumeOperations.getVolume(VOLUME_FULL_NAME);

    assertThat(
            volumeOperations.updateVolume(
                VOLUME_FULL_NAME, new UpdateVolumeRequestContent().newName(VOLUME_NAME)))
        .isEqualTo(before);
    volumeOperations.updateVolume(
        VOLUME_FULL_NAME,
        new UpdateVolumeRequestContent().newName(VOLUME_NAME).comment("new volume comment"));
    VolumeInfo updated = volumeOperations.getVolume(VOLUME_FULL_NAME);
    assertThat(updated.getVolumeId()).isEqualTo(before.getVolumeId());
    assertThat(updated.getComment()).isEqualTo("new volume comment");
  }
}
