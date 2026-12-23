package io.unitycatalog.server.auth.decorator;

import static io.unitycatalog.server.model.SecurableType.CATALOG;
import static io.unitycatalog.server.model.SecurableType.REGISTERED_MODEL;
import static io.unitycatalog.server.model.SecurableType.SCHEMA;
import static io.unitycatalog.server.model.SecurableType.TABLE;

import io.opensharing.recipient.RecipientResponse;
import io.opensharing.share.ShareResponse;
import io.unitycatalog.server.auth.TableHierarchy;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter.Mode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CatalogInfo;
import io.unitycatalog.server.model.CredentialInfo;
import io.unitycatalog.server.model.ExternalLocationInfo;
import io.unitycatalog.server.model.FunctionInfo;
import io.unitycatalog.server.model.RegisteredModelInfo;
import io.unitycatalog.server.model.SchemaInfo;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.model.TableInfo;
import io.unitycatalog.server.model.VolumeInfo;
import io.unitycatalog.server.persist.dao.TableInfoDAO;
import io.unitycatalog.server.service.AuthorizedService;
import java.util.HashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.expression.spel.SpelEvaluationException;

/**
 * Filters GET and LIST responses based on user authorization permissions.
 *
 * <p>{@link UnityAccessDecorator} creates a filter for each request to a method annotated with
 * {@link ResponseAuthorizeFilter}. The handler uses it to filter a list, authorize a single result,
 * or authorize IDs resolved by the handler. A deferred lookup with no matching object calls {@link
 * #completeAbsentResult()}. The decorator checks {@link #wasCalled()} before returning a successful
 * response.
 *
 * @see ResponseAuthorizeFilter
 * @see UnityAccessDecorator
 * @see AuthorizedService#applyResponseFilter
 */
public class ResultFilter {
  private static final Logger LOGGER = LoggerFactory.getLogger(ResultFilter.class);

  private final UUID principalId;
  private final String expression;
  private final String browseExpression;
  private final UnityAccessEvaluator evaluator;
  private final Map<SecurableType, UUID> resourceIds;
  private final Map<String, Object> nonResourceValues;
  private final KeyMapper keyMapper;
  private final AtomicBoolean called;
  private final Mode mode;

  /** Creates a response filter for a list handler. */
  public ResultFilter(
      UnityAccessEvaluator evaluator,
      UUID principalId,
      String expression,
      String browseExpression,
      Map<SecurableType, UUID> resourceIds,
      Map<String, Object> nonResourceValues,
      KeyMapper keyMapper) {
    this(
        evaluator,
        principalId,
        expression,
        browseExpression,
        resourceIds,
        nonResourceValues,
        keyMapper,
        Mode.LIST);
  }

  /** Binds the handler's authorization mode and the resources resolved from this request. */
  public ResultFilter(
      UnityAccessEvaluator evaluator,
      UUID principalId,
      String expression,
      String browseExpression,
      Map<SecurableType, UUID> resourceIds,
      Map<String, Object> nonResourceValues,
      KeyMapper keyMapper,
      Mode mode) {
    if (mode == Mode.UNSPECIFIED) {
      throw new IllegalArgumentException("ResultFilter requires a resolved authorization mode.");
    }
    this.mode = mode;
    this.principalId = principalId;
    this.expression = expression;
    this.browseExpression = browseExpression;
    this.evaluator = evaluator;
    this.resourceIds = resourceIds;
    this.nonResourceValues = nonResourceValues;
    this.keyMapper = keyMapper;
    this.called = new AtomicBoolean(false);
  }

  /**
   * Filters a list of resources based on the user's authorization permissions.
   *
   * <p>Each item supplies its own ID. The request normally supplies the parent IDs. Registered
   * model lists without parent filters resolve those IDs from the model's catalog and schema names.
   *
   * <p>Explicit denials filter out the item. Errors fail the request so a failed authorization
   * check cannot look like a successful list:
   *
   * <ul>
   *   <li>A 4xx {@link BaseException} filters out the item.
   *   <li>An {@code UNAVAILABLE} {@link BaseException} is rethrown unchanged. Callers receive its
   *       message as written, so it must not carry backend details.
   *   <li>Any other error is rethrown as a {@link BaseException} with the message {@code Failed to
   *       authorize list items}. It keeps the error code of a {@link BaseException} ({@code
   *       INTERNAL} otherwise) and the original error as its cause.
   * </ul>
   *
   * @param securableType The type of resources being filtered (TABLE, VOLUME, FUNCTION, etc.)
   * @param items The list of items to filter in-place. This list is modified by removing
   *     unauthorized items.
   * @param <T> The type of items in the list (e.g., TableInfo, VolumeInfo)
   * @throws RuntimeException if the securableType is already resolved in the pre-resolved IDs,
   *     which indicates a programming error
   */
  public <T> void filter(SecurableType securableType, List<T> items) {
    filter(securableType, items, null);
  }

  /** Filters a page, replacing BROWSE-only items with the supplied allowed fields. */
  public <T> void filter(SecurableType securableType, List<T> items, UnaryOperator<T> browseOnly) {
    if (mode == Mode.DEFERRED_SINGLE) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED, UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    }
    called.set(true);

    if (items == null || items.isEmpty()) {
      return;
    }

    LOGGER.debug("Filtering {} items with authorization expression", items.size());
    if (resourceIds.containsKey(securableType)) {
      // This simply indicates a bug in code.
      throw new RuntimeException("Securable type " + securableType + " is already resolved");
    }

    // One batch for the whole list: the checks on shared parents (metastore, catalog, schema) are
    // the same for every item, so they reach the authorizer once instead of once per item.
    long operationStartNanos = System.nanoTime();
    UnityAccessEvaluator.Batch batch =
        evaluator.batch(principalId, expression, nonResourceValues, operationStartNanos);
    UnityAccessEvaluator.Batch browseBatch =
        browseOnly != null && !browseExpression.isEmpty()
            ? evaluator.batch(principalId, browseExpression, nonResourceValues, operationStartNanos)
            : null;

    ListIterator<T> iterator = items.listIterator();
    while (iterator.hasNext()) {
      T item = iterator.next();
      try {
        Map<SecurableType, UUID> resourceIdsForItem =
            resolveResourceIdsForItem(securableType, item, resourceIds);
        T result = filterItem(item, resourceIdsForItem, browseOnly, batch, browseBatch);
        if (result == null) {
          iterator.remove();
        } else {
          iterator.set(result);
        }
      } catch (Exception e) {
        // SpEL wraps client errors from privilege checks.
        Throwable failure = e instanceof SpelEvaluationException ? e.getCause() : e;
        if (!(failure instanceof BaseException baseException)) {
          throw new BaseException(ErrorCode.INTERNAL, "Failed to authorize list items", e);
        }
        if (!baseException.getErrorCode().getHttpStatus().isClientError()) {
          // Keep UNAVAILABLE details (such as OPA outage messages); mask other server errors.
          if (baseException.getErrorCode() == ErrorCode.UNAVAILABLE) {
            throw baseException;
          }
          throw new BaseException(
              baseException.getErrorCode(), "Failed to authorize list items", baseException);
        }
        LOGGER.warn("Error evaluating authorization for item, filtering out: {}", e.getMessage());
        iterator.remove();
      }
    }

    LOGGER.debug("After filtering: {} items remain", items.size());
  }

  /** Filters a GET result only if its ID matches the resource resolved from the request. */
  public <T> T filterResult(SecurableType securableType, T item, UnaryOperator<T> browseOnly) {
    if (mode == Mode.DEFERRED_SINGLE) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED, UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    }
    called.set(true);
    if (!resolveResourceId(securableType, item).equals(resourceIds.get(securableType))) {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    }
    long operationStartNanos = System.nanoTime();
    UnityAccessEvaluator.Batch batch =
        evaluator.batch(principalId, expression, nonResourceValues, operationStartNanos);
    UnityAccessEvaluator.Batch browseBatch =
        browseOnly != null && !browseExpression.isEmpty()
            ? evaluator.batch(principalId, browseExpression, nonResourceValues, operationStartNanos)
            : null;
    T result = filterItem(item, resourceIds, browseOnly, batch, browseBatch);
    if (result == null) {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    }
    return result;
  }

  /**
   * Authorizes a deferred lookup using the table's resolved identity and canonical names.
   *
   * @param hierarchy the table and parent IDs and names captured by the repository
   * @throws BaseException with PERMISSION_DENIED if the mode is not deferred or the expression
   *     denies access, or INTERNAL if a request-bound ID conflicts with the hierarchy
   */
  public void authorizeResolved(TableHierarchy hierarchy) {
    requireDeferredSingle();
    called.set(false);
    Map<SecurableType, UUID> combined = new HashMap<>(resourceIds);
    Map<SecurableType, UUID> captured =
        Map.of(
            TABLE,
            hierarchy.tableId(),
            CATALOG,
            hierarchy.catalogId(),
            SCHEMA,
            hierarchy.schemaId());
    for (var entry : captured.entrySet()) {
      UUID boundId = combined.put(entry.getKey(), entry.getValue());
      if (boundId != null && !boundId.equals(entry.getValue())) {
        throw new BaseException(
            ErrorCode.INTERNAL, "Conflicting resource bindings for authorization.");
      }
    }
    boolean allowed;
    try {
      allowed =
          evaluator.evaluateTable(principalId, expression, combined, nonResourceValues, hierarchy);
    } catch (RuntimeException e) {
      Throwable failure = e instanceof SpelEvaluationException ? e.getCause() : e;
      if (failure instanceof BaseException baseException) {
        throw baseException;
      }
      throw new BaseException(ErrorCode.INTERNAL, "Failed to authorize resource", e);
    }
    if (!allowed) {
      throw new BaseException(ErrorCode.PERMISSION_DENIED, "Access denied.");
    }
    called.set(true);
  }

  /** Completes a deferred lookup that found no resource to authorize. */
  public void completeAbsentResult() {
    requireDeferredSingle();
    called.set(true);
  }

  private void requireDeferredSingle() {
    if (mode != Mode.DEFERRED_SINGLE) {
      throw new BaseException(
          ErrorCode.PERMISSION_DENIED, UnityAccessDecorator.ERR_AUTH_NOT_EXECUTED);
    }
  }

  private <T> T filterItem(
      T item,
      Map<SecurableType, UUID> ids,
      UnaryOperator<T> browseOnly,
      UnityAccessEvaluator.Batch batch,
      UnityAccessEvaluator.Batch browseBatch) {
    if (batch.evaluate(ids)) {
      return item;
    }
    if (browseBatch != null && browseBatch.evaluate(ids)) {
      return browseOnly.apply(item);
    }
    return null;
  }

  private Map<SecurableType, UUID> resolveResourceIdsForItem(
      SecurableType securableType, Object item, Map<SecurableType, UUID> preResolvedIds) {
    // First, resolve the item's own resource ID
    UUID itemId = resolveResourceId(securableType, item);
    Map<SecurableType, UUID> combined = new HashMap<>(preResolvedIds);
    combined.put(securableType, itemId);
    // Unscoped model listings resolve catalog and schema from the item.
    if (securableType == REGISTERED_MODEL
        && !preResolvedIds.containsKey(CATALOG)
        && !preResolvedIds.containsKey(SCHEMA)) {
      RegisteredModelInfo model = (RegisteredModelInfo) item;
      combined.putAll(
          keyMapper.mapResourceKeys(
              Map.of(CATALOG, model.getCatalogName(), SCHEMA, model.getSchemaName())));
    }
    return combined;
  }

  private UUID resolveResourceId(SecurableType securableType, Object item) {
    String id =
        switch (securableType) {
          // Table listings may filter over either the API model or the raw DAO (the Iceberg REST
          // listTables path passes DAOs straight through to avoid materializing a TableInfo).
          case TABLE ->
              item instanceof TableInfoDAO dao
                  ? dao.getId().toString()
                  : ((TableInfo) item).getTableId();
          case VOLUME -> ((VolumeInfo) item).getVolumeId();
          case FUNCTION -> ((FunctionInfo) item).getFunctionId();
          case REGISTERED_MODEL -> ((RegisteredModelInfo) item).getId();
          case CATALOG -> ((CatalogInfo) item).getId();
          case SCHEMA -> ((SchemaInfo) item).getSchemaId();
          case CREDENTIAL -> ((CredentialInfo) item).getId();
          case EXTERNAL_LOCATION -> ((ExternalLocationInfo) item).getId();
          case SHARE -> ((ShareResponse) item).id();
          case RECIPIENT -> ((RecipientResponse) item).id();
          default -> throw new RuntimeException("Unsupported securable type: " + securableType);
        };
    return UUID.fromString(id);
  }

  /**
   * Returns whether the filter has been called.
   *
   * <p>This method is used by {@link UnityAccessDecorator} to verify that methods annotated with
   * {@code @ResponseAuthorizeFilter} actually call the filter on successful responses. This is a
   * security enforcement mechanism to prevent data leakage when developers forget to filter
   * results.
   *
   * @return true after filtering a result, authorizing resolved IDs, or completing an absent result
   */
  public boolean wasCalled() {
    return called.get();
  }
}
