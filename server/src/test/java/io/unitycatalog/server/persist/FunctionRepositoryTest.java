package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateFunction;
import io.unitycatalog.server.model.CreateFunctionRequest;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.FunctionParameterInfo;
import io.unitycatalog.server.model.FunctionParameterInfos;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class FunctionRepositoryTest {
  @TempDatabase private TestDatabase testDatabase;

  private Repositories repositories;
  private SafeCloseable requestContext;

  @BeforeEach
  void setUp() {
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    repositories.getCatalogRepository().addCatalog(new CreateCatalog().name("c"));
    repositories.getSchemaRepository().createSchema(new CreateSchema().catalogName("c").name("s"));
  }

  @AfterEach
  void tearDown() {
    requestContext.close();
  }

  private static FunctionParameterInfo parameter(String name) {
    return new FunctionParameterInfo()
        .name(name)
        .typeText("int")
        .typeJson("{\"name\":\"" + name + "\",\"type\":\"integer\",\"nullable\":true}")
        .typeName(ColumnTypeName.INT)
        .position(0);
  }

  private static CreateFunction function(String name) {
    return new CreateFunction()
        .name(name)
        .catalogName("c")
        .schemaName("s")
        .inputParams(new FunctionParameterInfos().parameters(List.of(parameter("x"))))
        .returnParams(new FunctionParameterInfos().parameters(List.of(parameter("r"))))
        .dataType(ColumnTypeName.INT)
        .fullDataType("INT")
        .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
        .externalLanguage("python")
        .routineDefinition("return x")
        .parameterStyle(CreateFunction.ParameterStyleEnum.S)
        .isDeterministic(true)
        .sqlDataAccess(CreateFunction.SqlDataAccessEnum.NO_SQL)
        .isNullCall(false)
        .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
        .specificName(name);
  }

  private void assertRejected(CreateFunctionRequest request, String message) {
    FunctionRepository functions = repositories.getFunctionRepository();
    assertThatThrownBy(() -> functions.createFunction(request))
        .isInstanceOf(BaseException.class)
        .hasMessage(message)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThat(functions.listFunctions("c", "s", Optional.empty(), Optional.empty()).getFunctions())
        .isEmpty();
  }

  static Stream<Arguments> requestsWithoutStoredField() {
    return Stream.of(
        Arguments.of(
            (Consumer<CreateFunction>) f -> f.setParameterStyle(null),
            "parameter_style is required."),
        Arguments.of(
            (Consumer<CreateFunction>) f -> f.setRoutineBody(null), "routine_body is required."),
        Arguments.of(
            (Consumer<CreateFunction>) f -> f.setSecurityType(null), "security_type is required."),
        Arguments.of(
            (Consumer<CreateFunction>)
                f -> f.getInputParams().setParameters(Arrays.asList(parameter("x"), null)),
            "input_params must not contain null."),
        Arguments.of(
            (Consumer<CreateFunction>)
                f -> f.getInputParams().setParameters(List.of(parameter("x").name(null))),
            "name is required in each parameter of input_params."),
        Arguments.of(
            (Consumer<CreateFunction>)
                f -> f.getInputParams().setParameters(List.of(parameter("x").typeText(null))),
            "type_text is required in parameter 'x' of input_params."),
        Arguments.of(
            (Consumer<CreateFunction>)
                f -> f.getInputParams().setParameters(List.of(parameter("x").typeName(null))),
            "type_name is required in parameter 'x' of input_params."),
        Arguments.of(
            (Consumer<CreateFunction>)
                f -> f.getReturnParams().setParameters(List.of(parameter("r").typeText(null))),
            "type_text is required in parameter 'r' of return_params."),
        Arguments.of(
            (Consumer<CreateFunction>)
                f -> f.getReturnParams().setParameters(List.of(parameter("r").typeName(null))),
            "type_name is required in parameter 'r' of return_params."));
  }

  /**
   * A create without a field that the function or its parameter rows cannot be stored without is an
   * INVALID_ARGUMENT naming the field, and creates nothing.
   */
  @ParameterizedTest
  @MethodSource("requestsWithoutStoredField")
  void createFunctionRequiresStoredField(Consumer<CreateFunction> change, String message) {
    CreateFunction createFunction = function("f");
    change.accept(createFunction);
    assertRejected(new CreateFunctionRequest().functionInfo(createFunction), message);
  }

  @Test
  void createFunctionRequiresFunctionInfo() {
    assertRejected(new CreateFunctionRequest(), "function_info is required.");
  }

  /** The request the other cases change, with every field set, creates the function. */
  @Test
  void createFunctionWithEveryRequiredField() {
    repositories
        .getFunctionRepository()
        .createFunction(new CreateFunctionRequest().functionInfo(function("f")));
    assertThat(repositories.getFunctionRepository().getFunction("c.s.f").getInputParams())
        .isNotNull();
  }
}
