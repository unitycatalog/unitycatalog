package io.unitycatalog.server.service;

import io.unitycatalog.server.auth.decorator.AuthorizeValueExtractor;
import io.unitycatalog.server.model.CreateFunction;
import io.unitycatalog.server.model.CreateFunctionRequest;
import io.unitycatalog.server.utils.ValidationUtils;

/**
 * The catalog and schema that a create function request names in its {@code function_info}, which
 * {@link FunctionService#createFunction} authorizes. Both fail with a 400 when the request has no
 * {@code function_info}, so it is rejected during authorization instead of resolving a {@code
 * null.null} schema and surfacing as a 404.
 */
public final class CreateFunctionSchemaKeys {

  private CreateFunctionSchemaKeys() {}

  /** The {@code function_info.catalog_name} of the request. */
  public static class CatalogName implements AuthorizeValueExtractor {
    @Override
    public Object extract(Object body) {
      return functionInfo(body).getCatalogName();
    }
  }

  /** The {@code function_info.schema_name} of the request. */
  public static class SchemaName implements AuthorizeValueExtractor {
    @Override
    public Object extract(Object body) {
      return functionInfo(body).getSchemaName();
    }
  }

  private static CreateFunction functionInfo(Object body) {
    return ValidationUtils.checkNotNull(
        ((CreateFunctionRequest) body).getFunctionInfo(), "function_info is required.");
  }
}
