package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import io.unitycatalog.server.utils.Names;
import java.io.IOException;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * Reads a table identifier (the source and destination of a rename, the identifier of a commit) and
 * lowercases its namespace levels and its name.
 */
class LowercaseTableIdentifierDeserializer extends JsonDeserializer<TableIdentifier> {
  @Override
  public TableIdentifier deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
    JsonNode node = p.readValueAsTree();
    JsonNode levels = node.get("namespace");
    String[] lowered = new String[levels == null ? 0 : levels.size()];
    for (int i = 0; i < lowered.length; i++) {
      lowered[i] = Names.lower(levels.get(i).asText());
    }
    JsonNode name = node.get("name");
    if (name == null || name.isNull()) {
      throw ctxt.weirdStringException(
          null, TableIdentifier.class, "a table identifier needs a name");
    }
    return TableIdentifier.of(Namespace.of(lowered), Names.lower(name.asText()));
  }
}
