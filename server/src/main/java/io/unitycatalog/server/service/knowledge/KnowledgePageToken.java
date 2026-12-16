package io.unitycatalog.server.service.knowledge;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

/** Encodes positions and binds them to the scope of the original request. */
public final class KnowledgePageToken {
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

  private KnowledgePageToken() {}

  /** Hashes the ordered scope parts, with a newline between parts. */
  public static String scope(String... parts) {
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256")
              .digest(String.join("\n", parts).getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Encodes a scope and position as unpadded base64url JSON. */
  public static String encode(String scope, List<String> position) {
    ObjectNode root = MAPPER.createObjectNode().put("scope", scope);
    ArrayNode array = root.putArray("position");
    position.forEach(array::add);
    try {
      return Base64.getUrlEncoder().withoutPadding().encodeToString(MAPPER.writeValueAsBytes(root));
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Decodes the position, rejecting malformed tokens and scope changes. */
  public static List<String> decode(String token, String scope) {
    try {
      JsonNode root = MAPPER.readTree(Base64.getUrlDecoder().decode(token));
      if (root == null
          || !root.isObject()
          || root.size() != 2
          || !root.path("scope").isTextual()
          || !root.path("scope").textValue().equals(scope)
          || !root.path("position").isArray()) {
        throw invalid();
      }
      List<String> result = new ArrayList<>();
      for (JsonNode part : root.path("position")) {
        if (!part.isTextual()) throw invalid();
        result.add(part.textValue());
      }
      return result;
    } catch (IllegalArgumentException | IOException | NullPointerException e) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token", e);
    }
  }

  /** Returns a bounded page size, using the default when omitted or zero. */
  public static int pageSize(Integer requested, int max, int dflt) {
    if (requested == null || requested == 0) return dflt;
    if (requested < 0 || requested > max) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page size");
    }
    return requested;
  }

  private static BaseException invalid() {
    return new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid page token");
  }
}
