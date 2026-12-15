package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.decorator.ResultFilter;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.TableRepository;
import io.unitycatalog.server.utils.ObjectName;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies lookup, authorization rechecks, and failure handling for table existence. */
class TableServiceTest {
  private final TableRepository tables = mock(TableRepository.class);
  private final ResultFilter filter = mock(ResultFilter.class);

  @ParameterizedTest
  @EnumSource(
      value = ErrorCode.class,
      names = {"INTERNAL", "PERMISSION_DENIED", "INVALID_ARGUMENT", "NOT_FOUND", "UNAVAILABLE"})
  void tableExistsPreservesLookupErrors(ErrorCode errorCode) {
    BaseException failure = new BaseException(errorCode, "Lookup failed");
    when(tables.findTableHierarchy("catalog", "schema", "table")).thenThrow(failure);
    TableService service = newService(false);

    assertThatThrownBy(() -> service.tableExists(ObjectName.of("catalog.schema.table")))
        .isSameAs(failure);
  }

  @Test
  void disabledAuthorizationAnswersFromOneLookup() {
    when(tables.findTableHierarchy("catalog", "schema", "table"))
        .thenReturn(Optional.of(newHierarchy()));
    TableService service = newService(false);

    assertThat(
            service
                .tableExists(ObjectName.of("catalog.schema.table"))
                .aggregate()
                .join()
                .contentUtf8())
        .isEqualTo("{\"table_exists\":true}");
    verify(tables).findTableHierarchy("catalog", "schema", "table");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void repeatedReplacementsReturnARetryableFailure(boolean allowed) {
    when(tables.findTableHierarchy("catalog", "schema", "table"))
        .thenAnswer(invocation -> Optional.of(newHierarchy()));
    if (!allowed) {
      doThrow(new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied."))
          .when(filter)
          .authorizeResolved(any(TableHierarchy.class));
    }
    TableService service = newService(true);
    try (SafeCloseable ignored = pushResponseFilter()) {
      BaseException failure =
          assertThrows(
              BaseException.class,
              () -> service.tableExists(ObjectName.of("catalog.schema.table")));
      assertThat(failure.getErrorCode()).isEqualTo(ErrorCode.UNAVAILABLE);
      assertThat(failure).hasMessage("Table changed while checking existence; retry the request.");
      ServiceRequestContext context = ServiceRequestContext.current();
      AggregatedHttpResponse response =
          service
              .exceptionHandler()
              .handleException(context, context.request(), failure)
              .aggregate()
              .join();
      assertThat(response.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }
    verify(filter, times(3)).authorizeResolved(any(TableHierarchy.class));
    verify(tables, times(4)).findTableHierarchy("catalog", "schema", "table");
  }

  @Test
  void replacementStabilizingOnThirdAttemptReturnsTrue() {
    TableHierarchy original = newHierarchy();
    TableHierarchy firstReplacement = newHierarchy();
    TableHierarchy secondReplacement = newHierarchy();
    when(tables.findTableHierarchy("catalog", "schema", "table"))
        .thenReturn(Optional.of(original))
        .thenReturn(Optional.of(firstReplacement))
        .thenReturn(Optional.of(secondReplacement));
    doThrow(new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied."))
        .when(filter)
        .authorizeResolved(original);
    TableService service = newService(true);

    try (SafeCloseable ignored = pushResponseFilter()) {
      assertThat(
              service
                  .tableExists(ObjectName.of("catalog.schema.table"))
                  .aggregate()
                  .join()
                  .contentUtf8())
          .isEqualTo("{\"table_exists\":true}");
    }
    verify(filter).authorizeResolved(original);
    verify(filter).authorizeResolved(firstReplacement);
    verify(filter).authorizeResolved(secondReplacement);
    verify(tables, times(4)).findTableHierarchy("catalog", "schema", "table");
  }

  @ParameterizedTest
  @EnumSource(
      value = ErrorCode.class,
      names = {"INTERNAL", "PERMISSION_DENIED", "INVALID_ARGUMENT", "NOT_FOUND", "UNAVAILABLE"})
  void denialRecheckPreservesLookupErrors(ErrorCode errorCode) {
    BaseException failure = new BaseException(errorCode, "Recheck failed");
    when(tables.findTableHierarchy("catalog", "schema", "table"))
        .thenReturn(Optional.of(newHierarchy()))
        .thenThrow(failure);
    doThrow(new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied."))
        .when(filter)
        .authorizeResolved(any(TableHierarchy.class));
    TableService service = newService(true);
    try (SafeCloseable ignored = pushResponseFilter()) {
      assertThatThrownBy(() -> service.tableExists(ObjectName.of("catalog.schema.table")))
          .isSameAs(failure);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = ErrorCode.class,
      names = {"INTERNAL", "UNAVAILABLE"})
  void tableExistsPropagatesAuthorizationErrorsWithoutRechecking(ErrorCode errorCode) {
    TableHierarchy table = newHierarchy();
    when(tables.findTableHierarchy("catalog", "schema", "table")).thenReturn(Optional.of(table));
    BaseException failure = new BaseException(errorCode, "Authorization failed");
    doThrow(failure).when(filter).authorizeResolved(table);
    TableService service = newService(true);

    try (SafeCloseable ignored = pushResponseFilter()) {
      assertThatThrownBy(() -> service.tableExists(ObjectName.of("catalog.schema.table")))
          .isSameAs(failure);
    }
    verify(tables).findTableHierarchy("catalog", "schema", "table");
    verify(filter, never()).completeAbsentResult();
  }

  @Test
  void permissionOnTheOriginalTableDoesNotGrantAccessToAReplacement() {
    TableHierarchy original = newHierarchy();
    TableHierarchy replacement =
        new TableHierarchy(
            original.catalogId(),
            "catalog",
            original.schemaId(),
            "schema",
            UUID.randomUUID(),
            "table");
    when(tables.findTableHierarchy("catalog", "schema", "table"))
        .thenReturn(Optional.of(original))
        .thenReturn(Optional.of(replacement));
    BaseException denial = new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    doThrow(denial).when(filter).authorizeResolved(replacement);
    TableService service = newService(true);

    try (SafeCloseable ignored = pushResponseFilter()) {
      assertThatThrownBy(() -> service.tableExists(ObjectName.of("catalog.schema.table")))
          .isSameAs(denial);
    }
    verify(filter).authorizeResolved(original);
    verify(filter).authorizeResolved(replacement);
    verify(filter, never()).completeAbsentResult();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void renameDuringAuthorizationCompletesTheAbsentResult(boolean allowed) {
    AtomicBoolean renamed = new AtomicBoolean();
    TableHierarchy original = newHierarchy();
    when(tables.findTableHierarchy("catalog", "schema", "table"))
        .thenAnswer(
            invocation -> {
              if (renamed.get()) {
                return Optional.empty();
              }
              return Optional.of(original);
            });
    TableService service = newService(true);
    doAnswer(
            invocation -> {
              renamed.set(true);
              if (!allowed) {
                throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
              }
              return null;
            })
        .when(filter)
        .authorizeResolved(original);

    try (SafeCloseable ignored = pushResponseFilter()) {
      AggregatedHttpResponse response =
          service.tableExists(ObjectName.of("catalog.schema.table")).aggregate().join();
      assertThat(response.status()).isEqualTo(HttpStatus.OK);
      assertThat(response.contentUtf8()).isEqualTo("{\"table_exists\":false}");
    }
    verify(filter).completeAbsentResult();
    verify(tables, times(2)).findTableHierarchy("catalog", "schema", "table");
  }

  @Test
  void returnsFalseWhenStoredLegacyNameDisappearsDuringAuthorization() {
    String legacyName = "table+archive";
    TableHierarchy original =
        new TableHierarchy(
            UUID.randomUUID(),
            "catalog",
            UUID.randomUUID(),
            "schema",
            UUID.randomUUID(),
            legacyName);
    when(tables.findTableHierarchy("catalog", "schema", legacyName))
        .thenReturn(Optional.of(original))
        .thenReturn(Optional.empty());
    TableService service = newService(true);

    try (SafeCloseable ignored = pushResponseFilter()) {
      AggregatedHttpResponse response =
          service.tableExists(ObjectName.of("catalog.schema." + legacyName)).aggregate().join();
      assertThat(response.status()).isEqualTo(HttpStatus.OK);
      assertThat(response.contentUtf8()).isEqualTo("{\"table_exists\":false}");
    }
    verify(filter).authorizeResolved(original);
    verify(filter).completeAbsentResult();
    verify(tables, times(2)).findTableHierarchy("catalog", "schema", legacyName);
  }

  @Test
  void rejectsAnInvalidNameWhenTheInitialLookupFindsNoTable() {
    String legacyName = "table+archive";
    when(tables.findTableHierarchy("catalog", "schema", legacyName)).thenReturn(Optional.empty());
    TableService service = newService(true);

    try (SafeCloseable ignored = pushResponseFilter()) {
      assertThatThrownBy(() -> service.tableExists(ObjectName.of("catalog.schema." + legacyName)))
          .isInstanceOfSatisfying(
              BaseException.class,
              error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }
    verify(filter, never()).authorizeResolved(any(TableHierarchy.class));
    verify(filter, never()).completeAbsentResult();
    verify(tables).findTableHierarchy("catalog", "schema", legacyName);
  }

  private TableService newService(boolean authorizationEnabled) {
    Repositories repositories = mock(Repositories.class);
    when(repositories.getTableRepository()).thenReturn(tables);
    ServerProperties properties = mock(ServerProperties.class);
    when(properties.isAuthorizationEnabled()).thenReturn(authorizationEnabled);
    return new TableService(mock(UnityCatalogAuthorizer.class), repositories, properties);
  }

  private SafeCloseable pushResponseFilter() {
    ServiceRequestContext context =
        ServiceRequestContext.of(
            HttpRequest.of(HttpMethod.GET, "/tables/catalog.schema.table/exists"));
    context.setAttr(UnityAccessDecorator.RESULT_FILTER_ATTR, filter);
    return context.push();
  }

  private static TableHierarchy newHierarchy() {
    return new TableHierarchy(
        UUID.randomUUID(), "catalog", UUID.randomUUID(), "schema", UUID.randomUUID(), "table");
  }
}
