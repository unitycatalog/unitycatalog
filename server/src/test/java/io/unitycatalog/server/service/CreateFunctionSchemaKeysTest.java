package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.decorator.AuthorizeKeyLocator;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateFunction;
import io.unitycatalog.server.model.CreateFunctionRequest;
import io.unitycatalog.server.model.SecurableType;
import java.lang.reflect.Parameter;
import java.util.Arrays;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Reads the keys that {@link FunctionService#createFunction} authorizes from request bodies. */
class CreateFunctionSchemaKeysTest {

  private static Object authorizedKey(SecurableType type, CreateFunctionRequest request)
      throws Exception {
    Parameter body =
        FunctionService.class.getMethod("createFunction", CreateFunctionRequest.class)
            .getParameters()[0];
    AuthorizeResourceKey key =
        Arrays.stream(body.getAnnotationsByType(AuthorizeResourceKey.class))
            .filter(k -> k.value() == type)
            .findFirst()
            .orElseThrow();
    Map<String, Object> bodyMap =
        new ObjectMapper().convertValue(request, new TypeReference<>() {});
    return AuthorizeKeyLocator.from(key, body).findPayloadValue(request, bodyMap);
  }

  @ParameterizedTest
  @CsvSource({"CATALOG,c", "SCHEMA,s"})
  void readsTheNameFromFunctionInfo(SecurableType type, String name) throws Exception {
    CreateFunctionRequest request =
        new CreateFunctionRequest()
            .functionInfo(new CreateFunction().name("f").catalogName("c").schemaName("s"));
    assertThat(authorizedKey(type, request)).isEqualTo(name);
  }

  @ParameterizedTest
  @CsvSource({"CATALOG", "SCHEMA"})
  void missingFunctionInfoIsAnInvalidArgument(SecurableType type) {
    assertThatThrownBy(() -> authorizedKey(type, new CreateFunctionRequest()))
        .isInstanceOf(BaseException.class)
        .hasMessage("function_info is required.")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
  }
}
