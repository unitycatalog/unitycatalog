package io.unitycatalog.server.service.knowledge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.BigIntegerNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.math.BigDecimal;
import java.math.BigInteger;
import org.junit.jupiter.api.Test;

class CanonicalJsonTest {
  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  void sorts_keys_recursively() throws Exception {
    assertEquals("{\"a\":2,\"b\":1}", CanonicalJson.write(mapper.readTree("{\"b\":1,\"a\":2}")));
    assertEquals(
        "[{\"a\":true,\"z\":null}]",
        CanonicalJson.write(mapper.readTree("[{\"z\":null,\"a\":true}]")));
  }

  @Test
  void formats_numbers() {
    String[][] values = {
      {"0", "0"},
      {"-0.0", "0"},
      {"1", "1"},
      {"0.5", "0.5"},
      {"1e-7", "1e-7"},
      {"0.000001", "0.000001"},
      {"1e21", "1e+21"},
      {"123.456", "123.456"},
      {"1e20", "100000000000000000000"},
      {"1e23", "1e+23"},
      {"4.9e-324", "5e-324"},
      {"1.7976931348623157e308", "1.7976931348623157e+308"}
    };
    for (String[] v : values) {
      assertEquals(v[1], CanonicalJson.write(DoubleNode.valueOf(Double.parseDouble(v[0]))), v[0]);
    }
    assertEquals("1", CanonicalJson.write(IntNode.valueOf(1)));
    assertEquals("1", CanonicalJson.write(LongNode.valueOf(1)));
    assertEquals("1", CanonicalJson.write(BigIntegerNode.valueOf(BigInteger.ONE)));
    assertEquals("1", CanonicalJson.write(DecimalNode.valueOf(new BigDecimal("1.00"))));
    assertInvalid(DoubleNode.valueOf(Double.NaN));
    assertInvalid(DoubleNode.valueOf(Double.POSITIVE_INFINITY));
  }

  @Test
  void escapes_strings_minimally() {
    assertEquals(
        "\"é\\u0007\\n\\t\\\"\\\\\"", CanonicalJson.write(TextNode.valueOf("é\u0007\n\t\"\\")));
  }

  @Test
  void sorts_by_utf16_and_rejects_unpaired_surrogates() {
    ObjectNode obj = mapper.createObjectNode();
    obj.put(Character.toString((char) 0xe000), 1);
    obj.put("😀", 2);
    assertEquals("{\"😀\":2,\"" + (char) 0xe000 + "\":1}", CanonicalJson.write(obj));
    assertInvalid(TextNode.valueOf(Character.toString((char) 0xd800)));
    assertInvalid(TextNode.valueOf(Character.toString((char) 0xdc00)));
  }

  @Test
  void sha256_rejects_user_input_that_is_not_canonicalizable() {
    assertInvalid(TextNode.valueOf("\uD800"));
    assertInvalid(DoubleNode.valueOf(Double.NaN));
  }

  @Test
  void sha256_of_snippet_content_known_vector() throws Exception {
    JsonNode content =
        mapper.readTree(
            """
            {"synonyms":["Sales"],"display_name":"Café","body":"Revenue\\nTotal",
             "asset_links":[{"category":"SOURCE","asset_type":"ASSET_TYPE_EXTERNAL_URL",
             "asset_scope_id":"00000000-0000-0000-0000-000000000001",
             "asset_id":"https://example.org/doc"}]}
            """);
    assertEquals(
        "7db689520e1588045dac7d10559fdde44e48f0b19f5cc510bc1c9d2175a223ca",
        CanonicalJson.sha256Hex(content));
  }

  private static void assertInvalid(JsonNode node) {
    BaseException e = assertThrows(BaseException.class, () -> CanonicalJson.sha256Hex(node));
    assertEquals(ErrorCode.INVALID_ARGUMENT, e.getErrorCode());
    BaseException w = assertThrows(BaseException.class, () -> CanonicalJson.write(node));
    assertEquals(ErrorCode.INVALID_ARGUMENT, w.getErrorCode());
  }

  @Test
  void sha256_stable_under_key_reordering() throws Exception {
    assertEquals(
        CanonicalJson.sha256Hex(mapper.readTree("{\"a\":2,\"b\":1}")),
        CanonicalJson.sha256Hex(mapper.readTree("{\"b\":1,\"a\":2}")));
    assertEquals(
        "d3626ac30a87e6f7a6428233b3c68299976865fa5508e4267c5415c76af7a772",
        CanonicalJson.sha256Hex(mapper.readTree("{\"a\":2,\"b\":1}")));
  }
}
