package io.unitycatalog.server.auth.decorator;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.REGISTERED_MODEL;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;
import static io.unitycatalog.server.persist.model.Privileges.BROWSE;
import static io.unitycatalog.server.persist.model.Privileges.OWNER;
import static io.unitycatalog.server.persist.model.Privileges.READ_METADATA;
import static io.unitycatalog.server.persist.model.Privileges.USE_CATALOG;
import static io.unitycatalog.server.persist.model.Privileges.USE_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.opensharing.recipient.AuthenticationType;
import io.opensharing.recipient.RecipientResponse;
import io.opensharing.share.ShareResponse;
import io.unitycatalog.server.auth.AuthorizeExpressions;
import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.RegisteredModelInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.persist.model.Privileges;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

class ResultFilterTest {
  @Test
  void deferredLookupsRejectListAndSingleFiltering() {
    UnityAccessEvaluator evaluator = mock(UnityAccessEvaluator.class);
    ResultFilter filter =
        new ResultFilter(
            evaluator,
            UUID.randomUUID(),
            "true",
            "",
            Map.of(),
            Map.of(),
            mock(KeyMapper.class),
            Mode.DEFERRED_SINGLE);

    assertThatThrownBy(() -> filter.filter(TABLE, List.of(new TableInfo())))
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessage(UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    assertThatThrownBy(() -> filter.filterResult(TABLE, new TableInfo(), null))
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessage(UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    assertThat(filter.wasCalled()).isFalse();
    verifyNoInteractions(evaluator);
  }

  @Test
  void resultFilterRequiresResolvedMode() {
    assertThatThrownBy(
            () ->
                new ResultFilter(
                    mock(UnityAccessEvaluator.class),
                    UUID.randomUUID(),
                    "true",
                    "",
                    Map.of(),
                    Map.of(),
                    mock(KeyMapper.class),
                    Mode.UNSPECIFIED))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("ResultFilter requires a resolved authorization mode.");
  }

  @ParameterizedTest
  @EnumSource(
      value = Mode.class,
      names = {"LIST", "SINGLE"})
  void onlyDeferredLookupsMayAuthorizeResolvedOrCompleteAbsent(Mode mode) {
    UnityAccessEvaluator evaluator = mock(UnityAccessEvaluator.class);
    ResultFilter filter =
        new ResultFilter(
            evaluator,
            UUID.randomUUID(),
            "true",
            "",
            Map.of(),
            Map.of(),
            mock(KeyMapper.class),
            mode);

    TableHierarchy hierarchy =
        new TableHierarchy(
            UUID.randomUUID(),
            "analytics",
            UUID.randomUUID(),
            "reports",
            UUID.randomUUID(),
            "orders");
    assertThatThrownBy(() -> filter.authorizeResolved(hierarchy))
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessage(UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    assertThat(filter.wasCalled()).isFalse();
    assertThatThrownBy(filter::completeAbsentResult)
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED))
        .hasMessage(UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    assertThat(filter.wasCalled()).isFalse();
    verifyNoInteractions(evaluator);
  }

  @ParameterizedTest
  @CsvSource({"false,true", "true,false", "true,true"})
  void listFilteringKeepsEachItemsOwnDecision(boolean includeBrowse, boolean browseGranted)
      throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    KeyMapper keyMapper = mock(KeyMapper.class);
    UUID principal = UUID.randomUUID();
    UUID metastore = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    when(authorizer.authorize(principal, CATALOG, catalog, USE_CATALOG)).thenReturn(true);
    when(authorizer.authorize(principal, SCHEMA, schema, USE_SCHEMA)).thenReturn(true);
    when(authorizer.authorize(principal, CATALOG, catalog, BROWSE)).thenReturn(browseGranted);
    List<TableInfo> items = new ArrayList<>();
    List<String> allIds = new ArrayList<>();
    List<String> readable = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      UUID table = UUID.randomUUID();
      items.add(new TableInfo().tableId(table.toString()));
      allIds.add(table.toString());
      if (i % 2 == 0) {
        readable.add(table.toString());
      }
    }
    when(authorizer.authorizeAny(
            eq(principal), eq(TABLE), any(UUID.class), any(Privileges[].class)))
        .thenAnswer(invocation -> readable.contains(invocation.getArgument(2).toString()));

    new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            AuthorizeExpressions.GET_TABLE,
            includeBrowse ? AuthorizeExpressions.BROWSE_CATALOG : "",
            new HashMap<>(Map.of(METASTORE, metastore, CATALOG, catalog, SCHEMA, schema)),
            Map.of(),
            keyMapper)
        .filter(TABLE, items, BrowseOnlyConverter::toBrowseOnly);

    // Decisions are shared across items only for the same resource: alternating table grants must
    // still alternate after filtering.
    assertThat(items)
        .extracting(TableInfo::getTableId)
        .containsExactlyElementsOf(includeBrowse && browseGranted ? allIds : readable);
    assertThat(items)
        .filteredOn(item -> !Boolean.TRUE.equals(item.getBrowseOnly()))
        .extracting(TableInfo::getTableId)
        .containsExactlyElementsOf(readable);
    verify(authorizer, times(1)).authorize(principal, CATALOG, catalog, USE_CATALOG);
    verify(authorizer, times(1)).authorize(principal, SCHEMA, schema, USE_SCHEMA);
    verify(authorizer, times(includeBrowse ? 1 : 0)).authorize(principal, CATALOG, catalog, BROWSE);
    verifyNoInteractions(keyMapper);
  }

  /** A share or recipient is kept by the id in OpenSharing's own response for it. */
  @Test
  void listFilteringReadsTheIdsOfSharesAndRecipients() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID allowedShare = UUID.randomUUID();
    UUID deniedShare = UUID.randomUUID();
    UUID allowedRecipient = UUID.randomUUID();
    UUID deniedRecipient = UUID.randomUUID();
    when(authorizer.authorize(principal, SecurableType.SHARE, allowedShare, OWNER))
        .thenReturn(true);
    when(authorizer.authorize(principal, SecurableType.RECIPIENT, allowedRecipient, OWNER))
        .thenReturn(true);
    List<ShareResponse> shares = new ArrayList<>(List.of(share(allowedShare), share(deniedShare)));
    List<RecipientResponse> recipients =
        new ArrayList<>(List.of(recipient(allowedRecipient), recipient(deniedRecipient)));

    listFilter(authorizer, principal, "#authorize(#principal, #share, OWNER)")
        .filter(SecurableType.SHARE, shares);
    listFilter(authorizer, principal, "#authorize(#principal, #recipient, OWNER)")
        .filter(SecurableType.RECIPIENT, recipients);

    assertThat(shares).extracting(ShareResponse::id).containsExactly(allowedShare.toString());
    assertThat(recipients)
        .extracting(RecipientResponse::id)
        .containsExactly(allowedRecipient.toString());
  }

  /** A get answers with a share or recipient only if it is the one the request was checked for. */
  @Test
  void getRefusesAShareOrRecipientOtherThanTheOneAuthorized() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID shareId = UUID.randomUUID();
    UUID recipientId = UUID.randomUUID();
    when(authorizer.authorize(principal, SecurableType.SHARE, shareId, OWNER)).thenReturn(true);
    when(authorizer.authorize(principal, SecurableType.RECIPIENT, recipientId, OWNER))
        .thenReturn(true);
    ResultFilter shares =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#authorize(#principal, #share, OWNER)",
            "",
            Map.of(SecurableType.SHARE, shareId),
            Map.of(),
            mock(KeyMapper.class));
    ResultFilter recipients =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#authorize(#principal, #recipient, OWNER)",
            "",
            Map.of(SecurableType.RECIPIENT, recipientId),
            Map.of(),
            mock(KeyMapper.class));
    ShareResponse share = share(shareId);
    RecipientResponse recipient = recipient(recipientId);

    assertThat(shares.filterResult(SecurableType.SHARE, share, null)).isSameAs(share);
    assertThat(recipients.filterResult(SecurableType.RECIPIENT, recipient, null))
        .isSameAs(recipient);
    // One created under the name after the check has an id of its own.
    assertThatThrownBy(
            () -> shares.filterResult(SecurableType.SHARE, share(UUID.randomUUID()), null))
        .isInstanceOfSatisfying(
            BaseException.class,
            exception ->
                assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    assertThatThrownBy(
            () ->
                recipients.filterResult(
                    SecurableType.RECIPIENT, recipient(UUID.randomUUID()), null))
        .isInstanceOfSatisfying(
            BaseException.class,
            exception ->
                assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
  }

  private static ResultFilter listFilter(
      UnityCatalogAuthorizer authorizer, UUID principal, String expression) throws Exception {
    return new ResultFilter(
        new UnityAccessEvaluator(authorizer, true),
        principal,
        expression,
        "",
        new HashMap<>(),
        Map.of(),
        mock(KeyMapper.class));
  }

  private static ShareResponse share(UUID id) {
    return new ShareResponse(
        id.toString(), "share_" + id, null, null, Map.of(), List.of(), "owner");
  }

  private static RecipientResponse recipient(UUID id) {
    return new RecipientResponse(
        id.toString(), "recipient_" + id, null, AuthenticationType.TOKEN, null, "owner");
  }

  @ParameterizedTest
  @CsvSource({"true,true", "false,true", "true,false"})
  void resolvedAuthorizationUsesCapturedParents(boolean catalogGranted, boolean schemaGranted)
      throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    KeyMapper keyMapper = mock(KeyMapper.class);
    UUID principal = UUID.randomUUID();
    UUID table = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    when(authorizer.authorize(principal, CATALOG, catalog, USE_CATALOG)).thenReturn(catalogGranted);
    when(authorizer.authorize(principal, SCHEMA, schema, USE_SCHEMA)).thenReturn(schemaGranted);
    when(authorizer.authorize(principal, TABLE, table, OWNER)).thenReturn(true);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#authorize(#principal, #catalog, USE_CATALOG) && "
                + "#authorize(#principal, #schema, USE_SCHEMA) && "
                + "#authorize(#principal, #table, OWNER)",
            "",
            Map.of(METASTORE, UUID.randomUUID()),
            Map.of(),
            keyMapper,
            Mode.DEFERRED_SINGLE);
    TableHierarchy hierarchy =
        new TableHierarchy(catalog, "analytics", schema, "reports", table, "orders");
    if (catalogGranted && schemaGranted) {
      filter.authorizeResolved(hierarchy);
    } else {
      assertThatThrownBy(() -> filter.authorizeResolved(hierarchy))
          .isInstanceOfSatisfying(
              BaseException.class,
              error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    }
    assertThat(filter.wasCalled()).isEqualTo(catalogGranted && schemaGranted);
    verifyNoInteractions(keyMapper);
  }

  @Test
  void deferredAuthorizationCompletesOnlyAfterTheLatestSuccessfulAttempt() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID table = UUID.randomUUID();
    when(authorizer.authorize(principal, TABLE, table, OWNER)).thenReturn(true, false);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#authorize(#principal, #table, OWNER)",
            "",
            Map.of(),
            Map.of(),
            mock(KeyMapper.class),
            Mode.DEFERRED_SINGLE);
    TableHierarchy hierarchy =
        new TableHierarchy(
            UUID.randomUUID(), "analytics", UUID.randomUUID(), "reports", table, "orders");

    filter.authorizeResolved(hierarchy);
    assertThat(filter.wasCalled()).isTrue();
    assertThatThrownBy(() -> filter.authorizeResolved(hierarchy)).isInstanceOf(BaseException.class);
    assertThat(filter.wasCalled()).isFalse();

    filter.completeAbsentResult();
    assertThat(filter.wasCalled()).isTrue();
  }

  @Test
  void resolvedAuthorizationPreservesMatchingRequestBindings() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    KeyMapper keyMapper = mock(KeyMapper.class);
    UUID principal = UUID.randomUUID();
    UUID metastore = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    UUID schema = UUID.randomUUID();
    UUID table = UUID.randomUUID();
    when(authorizer.authorize(principal, METASTORE, metastore, OWNER)).thenReturn(true);
    when(authorizer.authorize(principal, CATALOG, catalog, BROWSE)).thenReturn(true);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#expected && #authorize(#principal, #metastore, OWNER) && #authorize(#principal,"
                + " #catalog, BROWSE)",
            "",
            Map.of(METASTORE, metastore, CATALOG, catalog, SCHEMA, schema, TABLE, table),
            Map.of("expected", true),
            keyMapper,
            Mode.DEFERRED_SINGLE);

    filter.authorizeResolved(
        new TableHierarchy(catalog, "analytics", schema, "reports", table, "orders"));

    assertThat(filter.wasCalled()).isTrue();
    verify(authorizer).authorize(principal, METASTORE, metastore, OWNER);
    verify(authorizer).authorize(principal, CATALOG, catalog, BROWSE);
    verifyNoInteractions(keyMapper);
  }

  @ParameterizedTest
  @EnumSource(
      value = SecurableType.class,
      names = {"TABLE", "SCHEMA", "CATALOG"})
  void resolvedAuthorizationRejectsConflictingRequestBindings(SecurableType type) {
    UnityAccessEvaluator evaluator = mock(UnityAccessEvaluator.class);
    ResultFilter filter =
        new ResultFilter(
            evaluator,
            UUID.randomUUID(),
            "true",
            "",
            Map.of(type, UUID.randomUUID()),
            Map.of(),
            mock(KeyMapper.class),
            Mode.DEFERRED_SINGLE);
    TableHierarchy hierarchy =
        new TableHierarchy(
            UUID.randomUUID(),
            "analytics",
            UUID.randomUUID(),
            "reports",
            UUID.randomUUID(),
            "orders");

    assertThatThrownBy(() -> filter.authorizeResolved(hierarchy))
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.INTERNAL))
        .hasMessage("Conflicting resource bindings for authorization.");
    assertThat(filter.wasCalled()).isFalse();
    verifyNoInteractions(evaluator);
  }

  @Test
  void mixedListKeepsFullMetadataFirstAndFiltersDeniedItems() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID fullId = UUID.randomUUID();
    UUID browseId = UUID.randomUUID();
    CatalogInfo full = new CatalogInfo().name("full").id(fullId.toString());
    CatalogInfo browse = new CatalogInfo().name("browse").id(browseId.toString());
    when(authorizer.authorizeAny(
            principal, CATALOG, fullId, OWNER, Privileges.MANAGE, USE_CATALOG, READ_METADATA))
        .thenReturn(true);
    when(authorizer.authorize(principal, CATALOG, fullId, BROWSE)).thenReturn(true);
    when(authorizer.authorize(principal, CATALOG, browseId, BROWSE)).thenReturn(true);
    List<CatalogInfo> items =
        new ArrayList<>(
            List.of(
                full, browse, new CatalogInfo().name("hidden").id(UUID.randomUUID().toString())));
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            AuthorizeExpressions.GET_CATALOG,
            AuthorizeExpressions.BROWSE_CATALOG,
            Map.of(METASTORE, UUID.randomUUID()),
            Map.of(),
            mock(KeyMapper.class));

    filter.filter(CATALOG, items, BrowseOnlyConverter::toBrowseOnly);

    assertThat(items).containsExactly(full, BrowseOnlyConverter.toBrowseOnly(browse));
    assertThat(items.get(0)).isSameAs(full);
    assertThat(browse.getBrowseOnly()).isNull();
    assertThat(filter.wasCalled()).isTrue();
    verify(authorizer, never()).authorize(principal, CATALOG, fullId, BROWSE);

    assertThatThrownBy(
            () ->
                filter.filter(
                    CATALOG,
                    new ArrayList<>(List.of(new CatalogInfo().name("invalid").id("invalid-id"))),
                    BrowseOnlyConverter::toBrowseOnly))
        .isInstanceOfSatisfying(
            BaseException.class,
            exception -> assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.INTERNAL))
        .hasRootCauseInstanceOf(IllegalArgumentException.class);

    assertThatThrownBy(
            () ->
                filter.filter(
                    CATALOG,
                    new ArrayList<>(List.of(browse, full)),
                    item -> {
                      throw new IllegalStateException("projection failed");
                    }))
        .isInstanceOf(BaseException.class)
        .hasMessage("Failed to authorize list items")
        .hasRootCauseMessage("projection failed");

    when(authorizer.authorize(principal, CATALOG, browseId, BROWSE))
        .thenThrow(new IllegalStateException("authorization failed"));
    assertThatThrownBy(
            () ->
                filter.filter(
                    CATALOG,
                    new ArrayList<>(List.of(browse, full)),
                    BrowseOnlyConverter::toBrowseOnly))
        .isInstanceOf(BaseException.class)
        .hasMessage("Failed to authorize list items")
        .hasRootCauseMessage("authorization failed");
  }

  @ParameterizedTest
  @CsvSource({"false,true,true", "true,false,true", "true,true,false"})
  void fallbackRequiresOptInGrantAndProjection(
      boolean includeBrowse, boolean browseGranted, boolean hasProjection) throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID catalogId = UUID.randomUUID();
    when(authorizer.authorize(principal, CATALOG, catalogId, BROWSE)).thenReturn(browseGranted);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            AuthorizeExpressions.GET_CATALOG,
            includeBrowse ? AuthorizeExpressions.BROWSE_CATALOG : "",
            Map.of(CATALOG, catalogId, METASTORE, UUID.randomUUID()),
            Map.of(),
            mock(KeyMapper.class));
    UnaryOperator<CatalogInfo> projection =
        hasProjection ? BrowseOnlyConverter::toBrowseOnly : null;

    assertThatThrownBy(
            () ->
                filter.filterResult(
                    CATALOG, new CatalogInfo().id(catalogId.toString()), projection))
        .isInstanceOfSatisfying(
            BaseException.class,
            exception ->
                assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    assertThat(filter.wasCalled()).isTrue();
  }

  @ParameterizedTest
  @CsvSource({"true,true", "false,true", "true,false", "false,false"})
  void getRequiresMatchingResourceId(boolean fullAccess, boolean sameId) throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID catalogId = UUID.randomUUID();
    CatalogInfo item =
        new CatalogInfo().name("catalog").id((sameId ? catalogId : UUID.randomUUID()).toString());
    when(authorizer.authorizeAny(
            principal, CATALOG, catalogId, OWNER, Privileges.MANAGE, USE_CATALOG, READ_METADATA))
        .thenReturn(fullAccess);
    when(authorizer.authorize(principal, CATALOG, catalogId, BROWSE)).thenReturn(true);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            AuthorizeExpressions.GET_CATALOG,
            fullAccess ? "" : AuthorizeExpressions.BROWSE_CATALOG,
            Map.of(CATALOG, catalogId, METASTORE, UUID.randomUUID()),
            Map.of(),
            mock(KeyMapper.class));

    if (sameId) {
      assertThat(filter.filterResult(CATALOG, item, BrowseOnlyConverter::toBrowseOnly))
          .isEqualTo(fullAccess ? item : BrowseOnlyConverter.toBrowseOnly(item));
    } else {
      assertThatThrownBy(
              () -> filter.filterResult(CATALOG, item, BrowseOnlyConverter::toBrowseOnly))
          .isInstanceOfSatisfying(
              BaseException.class,
              exception ->
                  assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.PERMISSION_DENIED));
    }
  }

  @Test
  void listFilteringPropagatesParentResolutionFailures() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    KeyMapper keyMapper = mock(KeyMapper.class);
    UUID principal = UUID.randomUUID();
    UUID allowedModelId = UUID.randomUUID();
    RegisteredModelInfo missingParentModel =
        new RegisteredModelInfo()
            .id(UUID.randomUUID().toString())
            .catalogName("catalog")
            .schemaName("missing_schema");
    RegisteredModelInfo allowedModel =
        new RegisteredModelInfo()
            .id(allowedModelId.toString())
            .catalogName("catalog")
            .schemaName("allowed_schema");
    RegisteredModelInfo model =
        new RegisteredModelInfo()
            .id(UUID.randomUUID().toString())
            .catalogName("catalog")
            .schemaName("schema");
    when(keyMapper.mapResourceKeys(Map.of(CATALOG, "catalog", SCHEMA, "missing_schema")))
        .thenThrow(
            new BaseException(ErrorCode.NOT_FOUND, "Schema not found: catalog.missing_schema"));
    when(keyMapper.mapResourceKeys(Map.of(CATALOG, "catalog", SCHEMA, "allowed_schema")))
        .thenReturn(Map.of(CATALOG, UUID.randomUUID(), SCHEMA, UUID.randomUUID()));
    when(authorizer.authorize(principal, REGISTERED_MODEL, allowedModelId, OWNER)).thenReturn(true);
    BaseException unavailableFailure =
        new BaseException(ErrorCode.UNAVAILABLE, "Catalog metadata is temporarily unavailable");
    BaseException failure =
        new BaseException(ErrorCode.INTERNAL, "Failed to load model parents: private-db-detail");
    RuntimeException unexpectedFailure =
        new IllegalStateException("Failed to open database session");
    when(keyMapper.mapResourceKeys(Map.of(CATALOG, "catalog", SCHEMA, "schema")))
        .thenThrow(unavailableFailure, failure, unexpectedFailure);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#authorize(#principal, #registered_model, OWNER)",
            "",
            Map.of(),
            Map.of(),
            keyMapper);

    assertThatThrownBy(() -> filter.filter(REGISTERED_MODEL, new ArrayList<>(List.of(model))))
        .isSameAs(unavailableFailure);

    assertThatThrownBy(() -> filter.filter(REGISTERED_MODEL, new ArrayList<>(List.of(model))))
        .isInstanceOf(BaseException.class)
        .hasMessage("Failed to authorize list items")
        .hasCause(failure)
        .extracting(error -> ((BaseException) error).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);

    assertThatThrownBy(() -> filter.filter(REGISTERED_MODEL, new ArrayList<>(List.of(model))))
        .isInstanceOf(BaseException.class)
        .hasMessage("Failed to authorize list items")
        .hasCause(unexpectedFailure)
        .extracting(error -> ((BaseException) error).getErrorCode())
        .isEqualTo(ErrorCode.INTERNAL);
    verifyNoInteractions(authorizer);

    List<RegisteredModelInfo> models = new ArrayList<>(List.of(missingParentModel, allowedModel));
    filter.filter(REGISTERED_MODEL, models);
    assertThat(models).containsExactly(allowedModel);
  }

  @Test
  void resolvedAuthorizationPropagatesFailures() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    KeyMapper keyMapper = mock(KeyMapper.class);
    UUID principal = UUID.randomUUID();
    UUID table = UUID.randomUUID();
    UUID catalog = UUID.randomUUID();
    TableHierarchy hierarchy =
        new TableHierarchy(catalog, "analytics", UUID.randomUUID(), "reports", table, "orders");
    BaseException failure = new BaseException(ErrorCode.INTERNAL, "Authorization unavailable");
    RuntimeException unexpectedFailure = new IllegalStateException("Authorization failed");
    when(authorizer.authorize(principal, CATALOG, catalog, USE_CATALOG))
        .thenThrow(failure, unexpectedFailure);
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "#authorize(#principal, #catalog, USE_CATALOG)",
            "",
            Map.of(METASTORE, UUID.randomUUID()),
            Map.of(),
            keyMapper,
            Mode.DEFERRED_SINGLE);

    assertThatThrownBy(() -> filter.authorizeResolved(hierarchy)).isSameAs(failure);
    assertThatThrownBy(() -> filter.authorizeResolved(hierarchy))
        .isInstanceOfSatisfying(
            BaseException.class,
            exception -> assertThat(exception.getErrorCode()).isEqualTo(ErrorCode.INTERNAL))
        .hasMessage("Failed to authorize resource")
        .hasRootCauseInstanceOf(IllegalStateException.class)
        .hasRootCauseMessage("Authorization failed");
  }

  @Test
  void listFilteringMasksBrowseProjectionServerError() throws Exception {
    UnityCatalogAuthorizer authorizer = mock(UnityCatalogAuthorizer.class);
    UUID principal = UUID.randomUUID();
    UUID catalogId = UUID.randomUUID();
    CatalogInfo catalog = new CatalogInfo().name("catalog").id(catalogId.toString());
    when(authorizer.authorize(principal, CATALOG, catalogId, BROWSE)).thenReturn(true);
    BaseException projectionFailure =
        new BaseException(ErrorCode.DATA_LOSS, "corrupt projection state");
    ResultFilter filter =
        new ResultFilter(
            new UnityAccessEvaluator(authorizer, true),
            principal,
            "false",
            "#authorize(#principal, #catalog, BROWSE)",
            Map.of(METASTORE, UUID.randomUUID()),
            Map.of(),
            mock(KeyMapper.class));

    assertThatThrownBy(
            () ->
                filter.filter(
                    CATALOG,
                    new ArrayList<>(List.of(catalog)),
                    item -> {
                      throw projectionFailure;
                    }))
        .isInstanceOfSatisfying(
            BaseException.class,
            error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.DATA_LOSS))
        .hasMessage("Failed to authorize list items")
        .hasCause(projectionFailure);
  }
}
