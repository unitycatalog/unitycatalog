package io.unitycatalog.server.service.knowledge;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.common.HttpResponse;

/** Serializes knowledge responses with absent optional fields omitted. */
final class KnowledgeJson {
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .findAndRegisterModules()
          .setSerializationInclusion(JsonInclude.Include.NON_NULL)
          .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  private KnowledgeJson() {}

  static HttpResponse response(Object value) {
    return HttpResponse.ofJson(MAPPER.valueToTree(value));
  }

  /** Returns one JSON Lines record, {@code {key: value}}, with its trailing newline. */
  static String line(String key, Object value) {
    ObjectNode line = MAPPER.createObjectNode();
    line.set(key, MAPPER.valueToTree(value));
    try {
      return MAPPER.writeValueAsString(line) + "\n";
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }
}
