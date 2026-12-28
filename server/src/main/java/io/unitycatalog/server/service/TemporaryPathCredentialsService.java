package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.EXTERNAL_LOCATION;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.service.credential.CredentialContext.Privilege.SELECT;
import static io.unitycatalog.server.service.credential.CredentialContext.Privilege.UPDATE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.server.annotation.Post;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.model.GenerateTemporaryPathCredential;
import io.unitycatalog.server.model.PathOperation;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils;
import io.unitycatalog.server.persist.utils.ExternalLocationUtils.LocationCredential;
import io.unitycatalog.server.service.credential.CredentialContext;
import io.unitycatalog.server.service.credential.CredentialUse;
import io.unitycatalog.server.service.credential.StorageCredentialVendor;
import io.unitycatalog.server.utils.NormalizedURL;
import io.unitycatalog.server.utils.ValidationUtils;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;

public class TemporaryPathCredentialsService implements UnityCatalogRestService {
  private final StorageCredentialVendor storageCredentialVendor;
  private final ExternalLocationUtils externalLocationUtils;

  public TemporaryPathCredentialsService(
      StorageCredentialVendor storageCredentialVendor,
      ExternalLocationUtils externalLocationUtils) {
    this.storageCredentialVendor = storageCredentialVendor;
    this.externalLocationUtils = externalLocationUtils;
  }

  private Set<CredentialContext.Privilege> pathOperationToPrivileges(PathOperation pathOperation) {
    return switch (pathOperation) {
      case PATH_READ -> Set.of(SELECT);
      case PATH_READ_WRITE, PATH_CREATE_TABLE -> Set.of(SELECT, UPDATE);
      case UNKNOWN_PATH_OPERATION -> Collections.emptySet();
    };
  }

  // ExternalLocationUtils.validatePathAccess refuses a path at, under, or above a managed table
  // for every caller, so step 3a below applies only to tables that are not managed.

  // The authorization will determine which securable to authorize against in this order:
  // 1. if the path is a parent of any data securable or external location, fail with error.
  // 2. if the path is a part of more than one data securable or more than one external location,
  //  fail with error.
  // 3. if the path is found to be part of one data securable:
  //   3a. if the path is found to belong to a table, user needs and only needs to have access to
  //    the table.
  //   3b. ditto for volume and registered_model
  // 4. Otherwise, the path must belong to one external location and user must have access to
  //  it.
  // This function will only set resource key for ONE of the table, volume, model, or external
  // location.

  // Once it decided which securable to authorize against:
  // a. For external location, it requires READ_FILES for reads, and +WRITE_FILES for writes
  //  and reads.
  // b. For table, it requires SELECT for reads, and +MODIFY for writes and reads.
  // c. For volume, it requires READ_VOLUME for reads, and +WRITE_VOLUME for writes and reads.
  //  Volume ownership satisfies both volume privileges.
  // d. For model,  it requires EXECUTE for reads, and OWNER for writes and reads.
  // e. Additionally for all data securables, it requires USE_CATALOG and USE_SCHEMA (or OWNER)
  //  of the parent catalog and schema.
  @Post("")
  @AuthorizeExpression(
      """
      #operation == 'PATH_READ' ? (
        (#table != null &&
         #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
         #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
         #authorizeAny(#principal, #table, OWNER, SELECT)) ||
        (#volume != null &&
         #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
         #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
         #authorizeAny(#principal, #volume, OWNER, READ_VOLUME)) ||
        (#registered_model != null &&
         #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
         #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
         #authorizeAny(#principal, #registered_model, OWNER, EXECUTE)) ||
        (#external_location != null &&
         #authorizeAny(#principal, #external_location, OWNER, READ_FILES))
      )
      : #operation == 'PATH_READ_WRITE' ? (
        (#table != null &&
         #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
         #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
         (#authorize(#principal, #table, OWNER) ||
          #authorizeAll(#principal, #table, SELECT, MODIFY))) ||
        (#volume != null &&
         #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
         #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
         (#authorize(#principal, #volume, OWNER) ||
          #authorizeAll(#principal, #volume, READ_VOLUME, WRITE_VOLUME))) ||
        (#registered_model != null &&
         #authorizeAny(#principal, #catalog, OWNER, USE_CATALOG) &&
         #authorizeAny(#principal, #schema, OWNER, USE_SCHEMA) &&
         #authorize(#principal, #registered_model, OWNER)) ||
        (#external_location != null &&
         (#authorize(#principal, #external_location, OWNER) ||
          #authorizeAll(#principal, #external_location, READ_FILES, WRITE_FILES)))
      )
      : #operation == 'PATH_CREATE_TABLE' ? (
        #no_overlap_with_data_securable &&
        #external_location != null &&
        #authorizeAny(#principal, #external_location, OWNER, CREATE_EXTERNAL_TABLE)
      )
      : #deny
      """)
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse generateTemporaryPathCredential(
      @AuthorizeResourceKey(value = EXTERNAL_LOCATION, key = "url") @AuthorizeKey(key = "operation")
          GenerateTemporaryPathCredential generateTemporaryPathCredential) {
    NormalizedURL location = NormalizedURL.from(generateTemporaryPathCredential.getUrl());
    ValidationUtils.checkArgument(location != null, "Storage location is null.");
    // The path check covers managed storage too, so its result is vended without another lookup.
    Optional<LocationCredential> credential =
        externalLocationUtils.getPathAccessCredential(location);
    return HttpResponse.ofJson(
        storageCredentialVendor.vendCredential(
            location,
            pathOperationToPrivileges(
                ValidationUtils.checkNotNull(
                    generateTemporaryPathCredential.getOperation(), "operation is required.")),
            CredentialUse.CLIENT,
            credential));
  }
}
