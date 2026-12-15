package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import io.unitycatalog.server.utils.LowercaseNameDeserializer;

/** Jackson mixin: lowercases the table {@code name} field of an Iceberg request. */
abstract class LowercaseNameMixin {
  @JsonDeserialize(using = LowercaseNameDeserializer.class)
  private String name;
}
