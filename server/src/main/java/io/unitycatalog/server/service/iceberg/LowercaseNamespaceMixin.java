package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import io.unitycatalog.server.utils.Names;
import java.io.IOException;
import org.apache.iceberg.catalog.Namespace;

/** Jackson mixin: lowercases the {@code namespace} levels of an Iceberg request. */
abstract class LowercaseNamespaceMixin {
  @JsonDeserialize(using = LowercaseNamespaceDeserializer.class)
  private Namespace namespace;

  static class LowercaseNamespaceDeserializer extends JsonDeserializer<Namespace> {
    @Override
    public Namespace deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
      String[] levels = p.readValueAs(String[].class);
      for (int i = 0; i < levels.length; i++) {
        levels[i] = Names.lower(levels[i]);
      }
      return Namespace.of(levels);
    }
  }
}
