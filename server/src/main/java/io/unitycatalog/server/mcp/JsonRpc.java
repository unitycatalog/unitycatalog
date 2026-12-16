package io.unitycatalog.server.mcp;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.ResponseHeaders;

/** JSON-RPC envelope construction and JSON serialization. */
final class JsonRpc {
  static final ObjectMapper MAPPER =
      new ObjectMapper()
          .findAndRegisterModules()
          .setSerializationInclusion(JsonInclude.Include.NON_NULL)
          .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  private JsonRpc() {}

  static HttpResponse error(HttpStatus status, JsonNode id, int code, String message) {
    return error(status, id, code, message, null);
  }

  static HttpResponse error(
      HttpStatus status, JsonNode id, int code, String message, String detail) {
    ObjectNode envelope = envelope(id);
    ObjectNode error = envelope.putObject("error").put("code", code).put("message", message);
    if (detail != null) error.put("data", detail);
    return response(status, envelope);
  }

  static HttpResponse result(JsonNode id, JsonNode result) {
    ObjectNode envelope = envelope(id);
    envelope.set("result", result);
    return response(HttpStatus.OK, envelope);
  }

  private static ObjectNode envelope(JsonNode id) {
    ObjectNode node = MAPPER.createObjectNode().put("jsonrpc", "2.0");
    node.set("id", id == null || id.isMissingNode() ? MAPPER.nullNode() : id);
    return node;
  }

  private static HttpResponse response(HttpStatus status, JsonNode value) {
    return HttpResponse.of(
        ResponseHeaders.builder(status).contentType(MediaType.JSON_UTF_8).build(),
        HttpData.ofUtf8(value.toString()));
  }
}
