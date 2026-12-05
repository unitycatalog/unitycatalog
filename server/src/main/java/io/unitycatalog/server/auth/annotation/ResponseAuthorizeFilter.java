package io.unitycatalog.server.auth.annotation;

import io.unitycatalog.server.auth.decorator.ResultFilter;
import io.unitycatalog.server.auth.decorator.UnityAccessDecorator;
import io.unitycatalog.server.service.AuthorizedService;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation to mark service methods that require response filtering for authorization.
 *
 * <p>When a method is annotated with {@code @ResponseAuthorizeFilter}, it indicates that the method
 * returns resources that must be authorized before a successful response. The service method must
 * use list filtering, single-result filtering, or resolved-ID authorization. A deferred lookup that
 * finds no resource completes through {@code completeAbsentResult()}.
 *
 * <p>This annotation works in conjunction with {@link AuthorizeExpression} to implement
 * authorization for GET and LIST operations. The {@link UnityAccessDecorator} creates a {@link
 * ResultFilter} instance and stores it in the request context. The service method retrieves this
 * filter and calls the appropriate authorization method.
 *
 * <p>The decorator rejects a successful response if the handler did not complete response
 * authorization.
 *
 * <p><b>Usage Example:</b>
 *
 * <pre>{@code
 * @Get("/tables")
 * @AuthorizeExpression("""#authorize(#principal, #catalog, USE_CATALOG) &&
 *                         #authorize(#principal, #schema, USE_SCHEMA)""")
 * @ResponseAuthorizeFilter
 * public HttpResponse listTables(
 *     @AuthorizeResourceKey(CATALOG) String catalogName,
 *     @AuthorizeResourceKey(SCHEMA) String schemaName) {
 *   List<TableInfo> tables = tableRepository.listTables(catalogName, schemaName);
 *   applyResponseFilter(TABLE, tables);  // Required in LIST mode
 *   return HttpResponse.ofJson(new ListTablesResponse().tables(tables));
 * }
 * }</pre>
 *
 * @see AuthorizeExpression
 * @see ResultFilter
 * @see AuthorizedService#applyResponseFilter
 * @see AuthorizedService#applyGetResponseFilter
 * @see AuthorizedService#authorizeResolved
 * @see AuthorizedService#completeAbsentResult
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface ResponseAuthorizeFilter {
  /**
   * How the handler authorizes its response. When omitted, the handler uses {@link Mode#LIST}
   * unless it declares the legacy {@code isList = false} setting.
   */
  Mode mode() default Mode.UNSPECIFIED;

  /**
   * Whether the handler returns a list.
   *
   * @deprecated Use {@link #mode()} for new handlers. Existing handlers using {@code isList =
   *     false} retain {@link Mode#SINGLE} behavior. Use only one of these settings.
   */
  @Deprecated
  boolean isList() default true;

  /** How the handler completes response authorization and when the decorator checks access. */
  enum Mode {
    /** The handler filters a page using {@link AuthorizedService#applyResponseFilter}. */
    LIST,
    /**
     * The handler calls {@link AuthorizedService#applyGetResponseFilter}. The decorator pre-checks
     * access when the BROWSE fallback is disabled.
     */
    SINGLE,
    /**
     * The handler calls {@link AuthorizedService#authorizeResolved} for a match or {@link
     * AuthorizedService#completeAbsentResult} for an absent lookup. Only the handler's
     * authorization expression applies. The {@link ResponseAuthorizeFilter#browse()} fallback is
     * unused.
     */
    DEFERRED_SINGLE,
    /** Use the legacy {@link ResponseAuthorizeFilter#isList()} setting to select the mode. */
    UNSPECIFIED
  }

  /**
   * Optional BROWSE fallback, evaluated only with {@code include_browse=true} after ordinary
   * authorization fails. The handler must supply a typed projection of the allowed response fields.
   */
  String browse() default "";
}
