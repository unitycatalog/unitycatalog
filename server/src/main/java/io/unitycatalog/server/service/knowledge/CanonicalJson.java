package io.unitycatalog.server.service.knowledge;

import com.fasterxml.jackson.databind.JsonNode;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

/** Serializes JSON using canonical key order, escaping and ECMAScript numbers. */
public final class CanonicalJson {
  private CanonicalJson() {}

  /** Returns the canonical JSON representation; rejects non-finite numbers and invalid strings. */
  public static String write(JsonNode node) {
    StringBuilder output = new StringBuilder();
    append(node, output);
    return output.toString();
  }

  /** Returns the SHA-256 digest of the canonical UTF-8 representation as lowercase hex. */
  public static String sha256Hex(JsonNode node) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(write(node).getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void append(JsonNode node, StringBuilder output) {
    if (node.isObject()) {
      List<String> keys = new ArrayList<>();
      node.fieldNames().forEachRemaining(keys::add);
      Collections.sort(keys);
      output.append('{');
      boolean first = true;
      for (String key : keys) {
        if (!first) output.append(',');
        first = false;
        appendString(key, output);
        output.append(':');
        append(node.get(key), output);
      }
      output.append('}');
    } else if (node.isArray()) {
      output.append('[');
      boolean first = true;
      for (JsonNode element : node) {
        if (!first) output.append(',');
        first = false;
        append(element, output);
      }
      output.append(']');
    } else if (node.isTextual()) {
      appendString(node.textValue(), output);
    } else if (node.isNumber()) {
      output.append(number(node.doubleValue()));
    } else if (node.isBoolean()) {
      output.append(node.booleanValue());
    } else if (node.isNull()) {
      output.append("null");
    } else {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Unsupported JSON value");
    }
  }

  private static void appendString(String value, StringBuilder output) {
    output.append('"');
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      switch (c) {
        case '"' -> output.append("\\\"");
        case '\\' -> output.append("\\\\");
        case '\b' -> output.append("\\b");
        case '\t' -> output.append("\\t");
        case '\n' -> output.append("\\n");
        case '\f' -> output.append("\\f");
        case '\r' -> output.append("\\r");
        default -> {
          if (c < 0x20) {
            output.append(String.format("\\u%04x", (int) c));
          } else if (Character.isHighSurrogate(c)) {
            if (i + 1 >= value.length() || !Character.isLowSurrogate(value.charAt(i + 1))) {
              throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid Unicode string");
            }
            output.append(c).append(value.charAt(++i));
          } else if (Character.isLowSurrogate(c)) {
            throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Invalid Unicode string");
          } else {
            output.append(c);
          }
        }
      }
    }
    output.append('"');
  }

  private static String number(double value) {
    if (!Double.isFinite(value)) {
      throw new BaseException(ErrorCode.INVALID_ARGUMENT, "Non-finite number");
    }
    if (value == 0) return "0";
    // Older JDKs do not always produce ECMAScript's shortest round-tripping decimal.
    BigDecimal exact = new BigDecimal(value);
    BigDecimal decimal = null;
    for (int precision = 1; precision <= 17; precision++) {
      BigDecimal candidate = exact.round(new MathContext(precision, RoundingMode.HALF_EVEN));
      if (Double.parseDouble(candidate.toString()) == value) {
        decimal = candidate.stripTrailingZeros();
        break;
      }
    }
    if (decimal == null) throw new IllegalStateException("Cannot format number");
    int exponent = decimal.precision() - decimal.scale() - 1;
    if (exponent >= -6 && exponent < 21) return decimal.toPlainString();
    String digits = decimal.unscaledValue().abs().toString();
    String mantissa = digits.length() == 1 ? digits : digits.charAt(0) + "." + digits.substring(1);
    return (value < 0 ? "-" : "") + mantissa + "e" + (exponent >= 0 ? "+" : "") + exponent;
  }
}
