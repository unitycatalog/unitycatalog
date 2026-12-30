package io.unitycatalog.server.persist;

import com.google.common.base.Suppliers;
import io.unitycatalog.server.audit.Auditor;
import io.unitycatalog.server.auth.decorator.KeyMapper;
import io.unitycatalog.server.observability.UnityCatalogMetrics;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.FileOperations;
import io.unitycatalog.server.persist.utils.FileOperationsImpl;
import io.unitycatalog.server.persist.utils.StorageLocationValidator;
import io.unitycatalog.server.service.credential.CachingCloudCredentialVendor;
import io.unitycatalog.server.service.credential.CloudCredentialVendor;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.service.credential.StorageCredentialVendorImpl;
import io.unitycatalog.server.service.credential.StorageLimits;
import io.unitycatalog.server.service.credential.aws.S3BucketRegions;
import io.unitycatalog.server.utils.GcpApplicationDefaultCredentials;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Objects;
import java.util.Optional;
import java.util.function.UnaryOperator;
import lombok.Getter;
import org.hibernate.SessionFactory;
import org.hibernate.dialect.H2Dialect;
import org.hibernate.engine.spi.SessionFactoryImplementor;

/**
 * Each server instance has a set of repositories that are used to interact with the database. This
 * class is used to create repositories once which are then shared across the server instance.
 */
@Getter
public class Repositories {
  private final SessionFactory sessionFactory;
  private final ExternalLocationUtils externalLocationUtils;
  private final StorageCredentialVendor storageCredentialVendor;
  private final StorageLocationValidator storageLocationValidator;
  // The vendor built here rather than injected, which the owner of this object closes.
  private final Optional<CloudCredentialVendor> ownedCloudCredentialVendor;
  private final FileOperations fileOperations;
  // Shared with the OpenSharing connector, so both sign for the same region, a configured one
  // first, and each bucket's region is looked up once.
  private final S3BucketRegions s3BucketRegions;

  private final CatalogRepository catalogRepository;
  private final SchemaRepository schemaRepository;
  private final TableRepository tableRepository;
  private final StagingTableRepository stagingTableRepository;
  private final VolumeRepository volumeRepository;
  private final UserRepository userRepository;
  private final OwnershipRepository ownershipRepository;
  private final MetastoreRepository metastoreRepository;
  private final FunctionRepository functionRepository;
  private final ModelRepository modelRepository;
  private final CredentialRepository credentialRepository;
  private final ExternalLocationRepository externalLocationRepository;
  private final DeltaCommitRepository deltaCommitRepository;
  private final DependencyRepository dependencyRepository;
  private final CleanupTaskRepository storageCleanupTaskRepository;
  private final TokenRevocationRepository tokenRevocationRepository;

  private final KeyMapper keyMapper;

  public Repositories(SessionFactory sessionFactory, ServerProperties serverProperties) {
    this(sessionFactory, serverProperties, null);
  }

  public Repositories(
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CloudCredentialVendor cloudCredentialVendor) {
    this(sessionFactory, serverProperties, cloudCredentialVendor, UnaryOperator.identity());
  }

  /** Creates repositories with {@link UnityCatalogMetrics#noop() no-op metrics}. */
  public Repositories(
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CloudCredentialVendor cloudCredentialVendor,
      UnaryOperator<FileOperations> fileOperationsDecorator) {
    this(sessionFactory, serverProperties, cloudCredentialVendor, fileOperationsDecorator, null);
  }

  /**
   * Creates repositories that record no audit events: {@code server.audit.sink} is not read here.
   * To audit, pass an {@link Auditor} to the full constructor, and close it when done.
   */
  public Repositories(
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CloudCredentialVendor cloudCredentialVendor,
      UnaryOperator<FileOperations> fileOperationsDecorator,
      UnityCatalogMetrics metrics) {
    this(
        sessionFactory,
        serverProperties,
        cloudCredentialVendor,
        fileOperationsDecorator,
        metrics,
        Optional.empty());
  }

  /**
   * @param cloudCredentialVendor an injected cloud credential vendor (e.g. a test mock), used as
   *     is, or {@code null} to build the default from {@code serverProperties}, which caches vended
   *     credentials when the storage credential cache is enabled. Owning the credential/file-IO
   *     chain here lets repositories read table storage (e.g. Delta commit files) without
   *     late-binding.
   * @param fileOperationsDecorator wraps the default {@link FileOperations} before use ({@link
   *     UnaryOperator#identity()} leaves it unchanged); lets tests map cloud IO to local storage.
   * @param metrics the domain metrics, or {@code null} for no-op metrics
   * @param auditor records audit events, or empty for none. The caller owns it and closes it, also
   *     when this constructor fails.
   */
  public Repositories(
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CloudCredentialVendor cloudCredentialVendor,
      UnaryOperator<FileOperations> fileOperationsDecorator,
      UnityCatalogMetrics metrics,
      Optional<Auditor> auditor) {
    this(
        sessionFactory,
        serverProperties,
        cloudCredentialVendor,
        fileOperationsDecorator,
        metrics,
        auditor,
        GcpApplicationDefaultCredentials.DEFAULT);
  }

  public Repositories(
      SessionFactory sessionFactory,
      ServerProperties serverProperties,
      CloudCredentialVendor cloudCredentialVendor,
      UnaryOperator<FileOperations> fileOperationsDecorator,
      UnityCatalogMetrics metrics,
      Optional<Auditor> auditor,
      GcpApplicationDefaultCredentials gcpDefaultCredentials) {
    GcpApplicationDefaultCredentials resolvedGcpDefaultCredentials =
        Objects.requireNonNullElse(gcpDefaultCredentials, GcpApplicationDefaultCredentials.DEFAULT);
    UnityCatalogMetrics resolvedMetrics =
        Objects.requireNonNullElseGet(metrics, UnityCatalogMetrics::noop);
    this.sessionFactory = sessionFactory;
    this.externalLocationUtils = new ExternalLocationUtils(sessionFactory);
    this.ownedCloudCredentialVendor =
        cloudCredentialVendor != null
            ? Optional.empty()
            : Optional.of(
                defaultCloudCredentialVendor(
                    serverProperties, resolvedGcpDefaultCredentials, resolvedMetrics));
    CloudCredentialVendor resolvedCloudCredentialVendor =
        ownedCloudCredentialVendor.orElse(cloudCredentialVendor);
    // Wrap the vendor before FileOperationsImpl captures it, so the server's own and cleanup vends
    // are audited too.
    StorageCredentialVendor vendor =
        new StorageCredentialVendorImpl(
            resolvedCloudCredentialVendor, externalLocationUtils, serverProperties);
    this.storageCredentialVendor = auditor.map(a -> a.wrap(vendor)).orElse(vendor);
    this.storageLocationValidator =
        new StorageLocationValidator(
            resolvedCloudCredentialVendor,
            externalLocationUtils::findCoveringCredential,
            Suppliers.memoize(() -> columnLengthUnit(sessionFactory)));
    this.s3BucketRegions = new S3BucketRegions(serverProperties.getS3Configurations());
    this.fileOperations =
        fileOperationsDecorator.apply(
            new FileOperationsImpl(storageCredentialVendor, s3BucketRegions));

    this.catalogRepository = new CatalogRepository(this, sessionFactory);
    this.schemaRepository = new SchemaRepository(this, sessionFactory);
    this.tableRepository =
        new TableRepository(this, sessionFactory, serverProperties, resolvedMetrics);
    this.stagingTableRepository =
        new StagingTableRepository(this, sessionFactory, serverProperties);
    this.volumeRepository = new VolumeRepository(this, sessionFactory);
    this.userRepository = new UserRepository(this, sessionFactory);
    this.ownershipRepository =
        new OwnershipRepository(userRepository, serverProperties.isAuthorizationEnabled(), auditor);
    this.metastoreRepository = new MetastoreRepository(this, sessionFactory);
    this.functionRepository = new FunctionRepository(this, sessionFactory);
    this.modelRepository = new ModelRepository(this, sessionFactory, serverProperties);
    this.credentialRepository =
        new CredentialRepository(
            this, sessionFactory, serverProperties, resolvedGcpDefaultCredentials);
    this.externalLocationRepository = new ExternalLocationRepository(this, sessionFactory);
    this.deltaCommitRepository =
        new DeltaCommitRepository(sessionFactory, serverProperties, fileOperations);
    this.dependencyRepository = new DependencyRepository();
    CleanupTaskRepository cleanupTasks = new StorageCleanupTaskRepository(sessionFactory);
    this.storageCleanupTaskRepository = auditor.map(a -> a.wrap(cleanupTasks)).orElse(cleanupTasks);
    this.tokenRevocationRepository = new TokenRevocationRepository(sessionFactory);

    // KeyMapper uses all the repositories above.
    this.keyMapper = new KeyMapper(this);
  }

  static CloudCredentialVendor defaultCloudCredentialVendor(
      ServerProperties serverProperties, UnityCatalogMetrics metrics) {
    return defaultCloudCredentialVendor(
        serverProperties, GcpApplicationDefaultCredentials.DEFAULT, metrics);
  }

  static CloudCredentialVendor defaultCloudCredentialVendor(
      ServerProperties serverProperties,
      GcpApplicationDefaultCredentials gcpDefaultCredentials,
      UnityCatalogMetrics metrics) {
    return serverProperties.isStorageCredentialCacheEnabled()
        ? new CachingCloudCredentialVendor(serverProperties, gcpDefaultCredentials, metrics)
        : new CloudCredentialVendor(serverProperties, gcpDefaultCredentials);
  }

  /**
   * H2 counts the length of a varchar in UTF-16 code units, and PostgreSQL and MySQL (utf8mb4) in
   * code points, so a character outside the BMP is one character there and two in H2.
   */
  private static StorageLimits.Unit columnLengthUnit(SessionFactory sessionFactory) {
    return sessionFactory.unwrap(SessionFactoryImplementor.class).getJdbcServices().getDialect()
            instanceof H2Dialect
        ? StorageLimits.Unit.UTF16_CODE_UNITS
        : StorageLimits.Unit.CODE_POINTS;
  }
}
