package io.unitycatalog.server.service.delta;

import io.unitycatalog.server.delta.model.DeltaCreateTableRequest;
import io.unitycatalog.server.delta.model.DeltaTableType;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnInfo;
import io.unitycatalog.server.model.CreateTable;
import io.unitycatalog.server.model.DataSourceFormat;
import io.unitycatalog.server.model.TableType;
import io.unitycatalog.server.service.delta.DeltaConsts.TableProperties;
import io.unitycatalog.server.utils.ColumnUtils;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Converts a {@link DeltaCreateTableRequest} (with typed Delta columns and kebab-case field names)
 * into the UC {@link CreateTable} (with UC {@link ColumnInfo}s and partition-index-per-column). The
 * server holds path params for catalog and schema; the rest comes from the request body.
 *
 * <p>Required-field checks (name, location, columns, protocol, table-type) apply to all tables. The
 * full UC catalog-managed contract ({@link UcManagedDeltaContract}) applies only to MANAGED tables;
 * EXTERNAL tables skip contract validation but still go through the same {@link
 * DeltaPropertyMapper} projection, so client-supplied synthetic keys (such as {@code
 * delta.feature.*} and {@code clusteringColumns}) are dropped and only the derived values are
 * stored.
 */
public final class DeltaCreateTableMapper {

  private DeltaCreateTableMapper() {}

  /**
   * Result of mapping a {@link DeltaCreateTableRequest}: the assembled UC {@link CreateTable}
   * together with the validated, normalized UniForm Iceberg fields ({@code Optional.empty()} when
   * no UniForm metadata was supplied). Callers thread the uniform fields straight to {@code
   * TableRepository.createTableForDelta} so the metadata-location is normalized exactly once at the
   * request boundary.
   */
  public record Result(
      CreateTable createTable,
      Optional<DeltaUniformUtils.UniformIcebergFields> uniformIcebergFields) {}

  public static Result toCreateTable(
      String catalog,
      String schema,
      DeltaCreateTableRequest req,
      ServerProperties serverProperties) {
    if (req == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Request body is required.");
    }
    if (req.getName() == null || req.getName().isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Table name is required.");
    }
    if (req.getLocation() == null || req.getLocation().isBlank()) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Table location is required.");
    }
    ColumnUtils.validateStructType(req.getColumns(), "columns");
    // A column-mapped table starts with the identities set-columns requires on every update.
    DeltaUpdateTableMapper.validateColumnMappingIdentities(
        req.getColumns().getFields(),
        DeltaUpdateTableMapper.ColumnMappingMode.parse(
            req.getProperties() == null
                ? null
                : req.getProperties().get(TableProperties.COLUMN_MAPPING_MODE)));

    TableType tableType = toUCTableType(req.getTableType());
    if (req.getProtocol() == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "protocol is required.");
    }
    if (req.getLastCommitTimestampMs() == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "last-commit-timestamp-ms is required.");
    }

    // deriveFromProtocol validates protocol shape (versions present, no null feature names);
    // run it before the MANAGED contract check, which assumes a well-formed protocol.
    Map<String, String> storedProperties = DeltaPropertyMapper.buildStoredProperties(req);

    // MANAGED-only: full UC catalog-managed contract (protocol versions + features + reader-subset
    // + domain-metadata consistency + properties). EXTERNAL tables get a pass: UC mirrors what the
    // client wrote; the Delta log is the source of truth.
    if (tableType == TableType.MANAGED) {
      UcManagedDeltaContract.validate(
          req.getProtocol(), req.getDomainMetadata(), req.getProperties(), serverProperties);
    }

    // Uniform property/block consistency mirrors the addCommit-time check (shared via
    // DeltaUniformUtils) so a table never starts in a state the next commit would reject.
    DeltaUniformUtils.validateConsistency(req.getProperties(), req.getUniform() != null);
    Optional<DeltaUniformUtils.UniformIcebergFields> uniformFields =
        DeltaUniformUtils.getUniformFields(req.getUniform());
    NormalizedURL location = DeltaLocations.fromDeltaCreate(req.getLocation());
    DeltaUniformUtils.validateCreate(uniformFields, location);

    List<ColumnInfo> columns = ColumnUtils.toColumnInfos(req.getColumns().getFields());
    ColumnUtils.applyPartitionColumns(columns, req.getPartitionColumns());

    CreateTable createTable =
        new CreateTable()
            .name(req.getName())
            .catalogName(catalog)
            .schemaName(schema)
            .tableType(tableType)
            .dataSourceFormat(DataSourceFormat.DELTA)
            .columns(columns)
            .comment(req.getComment())
            .storageLocation(location.toString())
            .properties(storedProperties);
    return new Result(createTable, uniformFields);
  }

  private static TableType toUCTableType(DeltaTableType type) {
    if (type == null) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "table-type is required.");
    }
    return switch (type) {
      case MANAGED -> TableType.MANAGED;
      case EXTERNAL -> TableType.EXTERNAL;
    };
  }
}
