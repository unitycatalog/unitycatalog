/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// This file is ported from core/src/main/java/org/apache/iceberg/rest/RESTObjectMapper.java in
// apache/iceberg.
package io.unitycatalog.server.service.iceberg;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.module.SimpleModule;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTSerializers;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;

public class IcebergObjectMapper {
  private static final JsonFactory FACTORY = new JsonFactory();
  private static final ObjectMapper MAPPER = new ObjectMapper(FACTORY);
  private static volatile boolean isInitialized = false;

  private IcebergObjectMapper() {}

  public static ObjectMapper mapper() {
    if (!isInitialized) {
      synchronized (IcebergObjectMapper.class) {
        if (!isInitialized) {
          MAPPER.setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);
          MAPPER.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
          MAPPER.setPropertyNamingStrategy(new PropertyNamingStrategies.KebabCaseStrategy());
          RESTSerializers.registerAll(MAPPER);
          // Names are stored lower-case, so every name that a request carries is lower-cased as
          // it is read, before authorization sees it.
          MAPPER.addMixIn(CreateTableRequest.class, LowercaseNameMixin.class);
          MAPPER.addMixIn(CreateNamespaceRequest.class, LowercaseNamespaceMixin.class);
          // Iceberg reads these two with parsers of its own, which field mixins do not reach.
          MAPPER.registerModule(
              new SimpleModule()
                  .addDeserializer(
                      RegisterTableRequest.class, new LowercaseRegisterTableDeserializer())
                  .addDeserializer(
                      TableIdentifier.class, new LowercaseTableIdentifierDeserializer()));
          isInitialized = true;
        }
      }
    }

    return MAPPER;
  }
}
