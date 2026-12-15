package io.unitycatalog.server.utils;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.deser.std.StringDeserializer;
import java.io.IOException;

/** Jackson deserializer that lowercases a string name via {@link Names#lower}. */
public class LowercaseNameDeserializer extends JsonDeserializer<String> {
  @Override
  public String deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
    // The standard String deserializer rejects non-string tokens (number, object, array) like a
    // plain String field; getValueAsString would turn them into null or their text.
    return Names.lower(StringDeserializer.instance.deserialize(p, ctxt));
  }
}
