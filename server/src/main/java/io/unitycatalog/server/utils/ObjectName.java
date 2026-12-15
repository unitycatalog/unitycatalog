package io.unitycatalog.server.utils;

import java.lang.reflect.Parameter;
import java.lang.reflect.ParameterizedType;
import java.util.Optional;

/**
 * A lowercased object name (or full name) bound from a URL path/query parameter. Armeria converts
 * the raw string with {@link #of(String)}; the authorization decorator applies {@link Names#lower}
 * to the same parameters, so authz and the handler see the same value.
 */
public record ObjectName(String value) {
  public static ObjectName of(String raw) {
    return new ObjectName(Names.lower(raw));
  }

  /** Whether {@code parameter} is an {@code ObjectName} or an {@code Optional<ObjectName>}. */
  public static boolean isNameParameter(Parameter parameter) {
    return parameter.getType() == ObjectName.class
        || (parameter.getType() == Optional.class
            && parameter.getParameterizedType() instanceof ParameterizedType generic
            && generic.getActualTypeArguments()[0] == ObjectName.class);
  }

  @Override
  public String toString() {
    return value;
  }
}
