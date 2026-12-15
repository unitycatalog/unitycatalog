package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import io.unitycatalog.server.utils.Names;
import java.io.IOException;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequestParser;

/** Reads a RegisterTableRequest with Iceberg's parser, then lowercases its table name. */
class LowercaseRegisterTableDeserializer extends JsonDeserializer<RegisterTableRequest> {
  @Override
  public RegisterTableRequest deserialize(JsonParser p, DeserializationContext ctxt)
      throws IOException {
    JsonNode node = p.readValueAsTree();
    RegisterTableRequest request = RegisterTableRequestParser.fromJson(node);
    return ImmutableRegisterTableRequest.copyOf(request).withName(Names.lower(request.name()));
  }
}
