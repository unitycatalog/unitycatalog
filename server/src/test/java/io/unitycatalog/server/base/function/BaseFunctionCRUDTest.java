package io.unitycatalog.server.base.function;

import static io.unitycatalog.server.utils.TestUtils.CATALOG_NAME;
import static io.unitycatalog.server.utils.TestUtils.CATALOG_NEW_NAME;
import static io.unitycatalog.server.utils.TestUtils.COMMON_ENTITY_NAME;
import static io.unitycatalog.server.utils.TestUtils.FUNCTION_FULL_NAME;
import static io.unitycatalog.server.utils.TestUtils.FUNCTION_NAME;
import static io.unitycatalog.server.utils.TestUtils.SCHEMA_NAME;
import static org.apache.iceberg.view.ViewProperties.COMMENT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.unitycatalog.client.ApiException;
import io.unitycatalog.client.model.ColumnTypeName;
import io.unitycatalog.client.model.CreateCatalog;
import io.unitycatalog.client.model.CreateFunction;
import io.unitycatalog.client.model.CreateFunctionRequest;
import io.unitycatalog.client.model.CreateSchema;
import io.unitycatalog.client.model.FunctionInfo;
import io.unitycatalog.client.model.FunctionParameterInfo;
import io.unitycatalog.client.model.FunctionParameterInfos;
import io.unitycatalog.client.model.UpdateCatalog;
import io.unitycatalog.server.base.BaseCRUDTest;
import io.unitycatalog.server.base.ServerConfig;
import io.unitycatalog.server.base.schema.SchemaOperations;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.persist.dao.FunctionInfoDAO;
import io.unitycatalog.server.persist.dao.SchemaInfoDAO;
import io.unitycatalog.server.testdatabase.SupportedDatabase;
import io.unitycatalog.server.utils.TestUtils;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.hibernate.Session;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public abstract class BaseFunctionCRUDTest extends BaseCRUDTest {
  protected SchemaOperations schemaOperations;
  protected FunctionOperations functionOperations;

  protected abstract SchemaOperations createSchemaOperations(ServerConfig serverConfig);

  protected abstract FunctionOperations createFunctionOperations(ServerConfig serverConfig);

  @BeforeEach
  @Override
  public void setUp() {
    super.setUp();
    schemaOperations = createSchemaOperations(serverConfig);
    functionOperations = createFunctionOperations(serverConfig);
  }

  protected void createCommonResources() throws ApiException {
    CreateCatalog createCatalog = new CreateCatalog().name(CATALOG_NAME).comment(COMMENT);
    catalogOperations.createCatalog(createCatalog);
    schemaOperations.createSchema(new CreateSchema().name(SCHEMA_NAME).catalogName(CATALOG_NAME));
  }

  protected void assertFunction(FunctionInfo functionInfo, String functionName) {
    assertThat(functionInfo.getName()).isEqualTo(functionName);
    assertThat(functionInfo.getCatalogName()).isEqualTo(CATALOG_NAME);
    assertThat(functionInfo.getSchemaName()).isEqualTo(SCHEMA_NAME);
    assertThat(functionInfo.getFunctionId()).isNotNull();
  }

  private static FunctionParameterInfo functionParameter(String name, int position) {
    return new FunctionParameterInfo()
        .name(name)
        .typeName(ColumnTypeName.INT)
        .typeText("int")
        .typeJson("{\"type\":\"int\"}")
        .position(position);
  }

  @Test
  public void testFunctionCRUD() throws Exception {
    assertThatThrownBy(() -> functionOperations.getFunction(FUNCTION_FULL_NAME))
        .isInstanceOf(Exception.class);
    // Create a catalog
    createCommonResources();

    // Create a function
    System.out.println("Testing create function..");
    FunctionParameterInfos functionParameterInfos =
        new FunctionParameterInfos()
            .parameters(
                List.of(
                    // Submitted out of position order, so only ordering by position returns
                    // them in order
                    functionParameter("gamma", 3),
                    new FunctionParameterInfo()
                        .name("param1")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        // Over 255 chars so the CRUD round trip covers a long type_json
                        .typeJson(
                            "{\"name\":\"param1\",\"type\":\"int\",\"nullable\":false,"
                                + "\"metadata\":{\"comment\":\""
                                + "x".repeat(300)
                                + "\"}}")
                        .position(0),
                    functionParameter("beta", 2),
                    functionParameter("zeta", 1)));
    CreateFunction createFunction =
        new CreateFunction()
            .name(FUNCTION_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .comment(COMMENT)
            .externalLanguage("python")
            .dataType(ColumnTypeName.INT)
            .fullDataType("Integer")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
            .routineDefinition("def test():\n  return 1")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName("test")
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.NO_SQL)
            .inputParams(functionParameterInfos);
    CreateFunctionRequest createFunctionRequest =
        new CreateFunctionRequest().functionInfo(createFunction);
    FunctionInfo functionInfo = functionOperations.createFunction(createFunctionRequest);
    assertFunction(functionInfo, FUNCTION_NAME);

    // Create another function to test pagination
    FunctionParameterInfos functionParameterInfos2 =
        new FunctionParameterInfos()
            .parameters(
                List.of(
                    new FunctionParameterInfo()
                        .name("param2")
                        .typeName(ColumnTypeName.INT)
                        .typeText("int")
                        .typeJson("{\"type\":\"int\"}")
                        .position(0)));
    CreateFunction createFunction2 =
        new CreateFunction()
            .name(COMMON_ENTITY_NAME)
            .catalogName(CATALOG_NAME)
            .schemaName(SCHEMA_NAME)
            .parameterStyle(CreateFunction.ParameterStyleEnum.S)
            .isDeterministic(true)
            .comment(COMMENT)
            .externalLanguage("python")
            .dataType(ColumnTypeName.INT)
            .fullDataType("Integer")
            .isNullCall(false)
            .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
            .routineDefinition("def test():\n  return 1")
            .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
            .specificName("test")
            .sqlDataAccess(CreateFunction.SqlDataAccessEnum.NO_SQL)
            .inputParams(functionParameterInfos2);
    CreateFunctionRequest createFunctionRequest2 =
        new CreateFunctionRequest().functionInfo(createFunction2);
    FunctionInfo functionInfo2 = functionOperations.createFunction(createFunctionRequest2);
    assertFunction(functionInfo2, COMMON_ENTITY_NAME);

    // List functions
    System.out.println("Testing list functions..");
    Iterable<FunctionInfo> functionInfos =
        functionOperations.listFunctions(CATALOG_NAME, SCHEMA_NAME, Optional.empty());
    assertThat(functionInfos)
        .as(
            "Function with ID '%s' and parameter '%s' does not exist",
            functionInfo.getFunctionId(), "param1")
        .anySatisfy(
            f -> {
              assertThat(f.getFunctionId()).isNotNull().isEqualTo(functionInfo.getFunctionId());
              assertThat(f.getInputParams())
                  .isNotNull()
                  .extracting(
                      FunctionParameterInfos::getParameters,
                      Assertions.as(InstanceOfAssertFactories.list(FunctionParameterInfo.class)))
                  .isNotNull()
                  .anySatisfy(parameter -> assertThat(parameter.getName()).isEqualTo("param1"));
            });

    // List functions with page token
    System.out.println("Testing list functions with page token..");
    functionInfos =
        functionOperations.listFunctions(CATALOG_NAME, SCHEMA_NAME, Optional.of(FUNCTION_NAME));
    assertThat(functionInfos)
        .as(
            "Function with ID '%s' and parameter '%s' does not exist",
            functionInfo2.getFunctionId(), "param2")
        .noneSatisfy(f -> assertThat(f.getFunctionId()).isEqualTo(functionInfo.getFunctionId()))
        .anySatisfy(
            f -> {
              assertThat(f.getFunctionId()).isNotNull().isEqualTo(functionInfo2.getFunctionId());
              assertThat(f.getInputParams())
                  .isNotNull()
                  .extracting(
                      FunctionParameterInfos::getParameters,
                      Assertions.as(InstanceOfAssertFactories.list(FunctionParameterInfo.class)))
                  .isNotNull()
                  .anySatisfy(parameter -> assertThat(parameter.getName()).isEqualTo("param2"));
            });

    // Get function
    System.out.println("Testing get function..");
    FunctionInfo retrievedFunctionInfo = functionOperations.getFunction(FUNCTION_FULL_NAME);
    // The create response keeps the order it was given; get returns the parameters by position.
    assertThat(retrievedFunctionInfo)
        .usingRecursiveComparison()
        .ignoringCollectionOrderInFields("inputParams.parameters")
        .isEqualTo(functionInfo);
    assertThat(retrievedFunctionInfo.getInputParams().getParameters())
        .extracting(FunctionParameterInfo::getPosition)
        .isSorted();

    // now update the parent catalog
    UpdateCatalog updateCatalog = new UpdateCatalog().newName(CATALOG_NEW_NAME);
    catalogOperations.updateCatalog(CATALOG_NAME, updateCatalog);
    // get the function again
    FunctionInfo retrievedFunctionInfoAfterCatUpdate =
        functionOperations.getFunction(CATALOG_NEW_NAME + "." + SCHEMA_NAME + "." + FUNCTION_NAME);
    assertThat(retrievedFunctionInfoAfterCatUpdate.getFunctionId())
        .isEqualTo(retrievedFunctionInfo.getFunctionId());

    // Delete function
    System.out.println("Testing delete function..");
    functionOperations.deleteFunction(
        CATALOG_NEW_NAME + "." + SCHEMA_NAME + "." + FUNCTION_NAME, true);
    assertThat(functionOperations.listFunctions(CATALOG_NEW_NAME, SCHEMA_NAME, Optional.empty()))
        .as("Function with ID '%s' exists", functionInfo.getFunctionId())
        .noneSatisfy(f -> assertThat(f.getFunctionId()).isEqualTo(functionInfo.getFunctionId()));

    // Deletes that race a concurrent write or cascade, each on its own schema.
    assertDeleteRacingADropIsNotFound();
    assertForceSchemaDeleteDeletesItsFunctions();

    // A create that races a delete of its schema, on its own schema.
    assertCreateRacingASchemaDeleteFindsNoSchema();
    assertCreatesShareTheSchemaLock();
  }

  /**
   * Creates the schema {@code schema} in the catalog the CRUD scenario renamed to {@link
   * TestUtils#CATALOG_NEW_NAME}, and a function with two input parameters in it for each of {@code
   * functionNames}.
   */
  private void createSchemaWithFunctions(String schema, String... functionNames)
      throws ApiException {
    schemaOperations.createSchema(new CreateSchema().name(schema).catalogName(CATALOG_NEW_NAME));
    for (String name : functionNames) {
      functionOperations.createFunction(functionRequest(schema, name));
    }
  }

  /** A request to create the function {@code name} with two input parameters in {@code schema}. */
  private static CreateFunctionRequest functionRequest(String schema, String name) {
    return new CreateFunctionRequest()
        .functionInfo(
            new CreateFunction()
                .name(name)
                .catalogName(CATALOG_NEW_NAME)
                .schemaName(schema)
                .parameterStyle(CreateFunction.ParameterStyleEnum.S)
                .isDeterministic(true)
                .externalLanguage("python")
                .dataType(ColumnTypeName.INT)
                .fullDataType("Integer")
                .isNullCall(false)
                .routineBody(CreateFunction.RoutineBodyEnum.EXTERNAL)
                .routineDefinition("def test():\n  return 1")
                .securityType(CreateFunction.SecurityTypeEnum.DEFINER)
                .specificName("test")
                .sqlDataAccess(CreateFunction.SqlDataAccessEnum.NO_SQL)
                // The CLI requires at least one input parameter.
                .inputParams(
                    new FunctionParameterInfos()
                        .parameters(
                            List.of(functionParameter("a", 0), functionParameter("b", 1)))));
  }

  /** A delete that waits for a concurrent delete of the function reports it as not found. */
  private void assertDeleteRacingADropIsNotFound() throws Exception {
    String schema = "drop_race";
    createSchemaWithFunctions(schema, FUNCTION_NAME);
    String fullName = CATALOG_NEW_NAME + "." + schema + "." + FUNCTION_NAME;
    UUID id = UUID.fromString(functionOperations.getFunction(fullName).getFunctionId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> {
                  held.createMutationQuery(
                          "delete from FunctionParameterInfoDAO where function.id = :id")
                      .setParameter("id", id)
                      .executeUpdate();
                  held.createMutationQuery("delete from FunctionInfoDAO where id = :id")
                      .setParameter("id", id)
                      .executeUpdate();
                },
                () -> {
                  functionOperations.deleteFunction(fullName, true);
                  return null;
                }),
        ErrorCode.NOT_FOUND,
        "Function not found");
  }

  /** A force schema delete deletes every function in the schema, and their parameters. */
  private void assertForceSchemaDeleteDeletesItsFunctions() throws Exception {
    String schema = "cascade_schema";
    createSchemaWithFunctions(schema, "cascade_a", "cascade_b");
    UUID schemaId =
        UUID.fromString(schemaOperations.getSchema(CATALOG_NEW_NAME + "." + schema).getSchemaId());

    List<UUID> functionIds;
    try (Session session = testDatabase.sessionFactory().openSession()) {
      functionIds =
          session
              .createSelectionQuery(
                  "select id from FunctionInfoDAO where schemaId = :id", UUID.class)
              .setParameter("id", schemaId)
              .getResultList();
    }
    assertThat(functionIds).hasSize(2);

    schemaOperations.deleteSchema(CATALOG_NEW_NAME + "." + schema, Optional.of(true));

    try (Session session = testDatabase.sessionFactory().openSession()) {
      assertThat(
              session
                  .createSelectionQuery(
                      "select count(*) from FunctionInfoDAO where schemaId = :id", Long.class)
                  .setParameter("id", schemaId)
                  .getSingleResult())
          .isZero();
      assertThat(
              session
                  .createSelectionQuery(
                      "select count(*) from FunctionParameterInfoDAO p"
                          + " where p.function.id in :ids",
                      Long.class)
                  .setParameterList("ids", functionIds)
                  .getSingleResult())
          .isZero();
    }
  }

  /** A function create that waits for a delete of its schema finds no schema, leaving no orphan. */
  private void assertCreateRacingASchemaDeleteFindsNoSchema() throws Exception {
    String schema = "create_race";
    createSchemaWithFunctions(schema);
    UUID id =
        UUID.fromString(schemaOperations.getSchema(CATALOG_NEW_NAME + "." + schema).getSchemaId());

    TestUtils.assertApiException(
        () ->
            runBlockedByHeldWrite(
                held -> deleteRow(held, SchemaInfoDAO.class, id),
                () -> functionOperations.createFunction(functionRequest(schema, FUNCTION_NAME))),
        ErrorCode.SCHEMA_NOT_FOUND,
        "Schema not found");

    assertThat(countChildren(FunctionInfoDAO.class, "schemaId", id)).isZero();
  }

  /**
   * A function create does not wait for another create's shared lock on the schema row on
   * PostgreSQL and MySQL; H2 has no shared row lock and waits.
   */
  private void assertCreatesShareTheSchemaLock() throws Exception {
    String schema = "shared_lock";
    createSchemaWithFunctions(schema);
    UUID id =
        UUID.fromString(schemaOperations.getSchema(CATALOG_NEW_NAME + "." + schema).getSchemaId());

    if (SupportedDatabase.selected() == SupportedDatabase.H2) {
      runBlockedByHeldWrite(
          held -> lockShared(held, SchemaInfoDAO.class, id),
          () -> functionOperations.createFunction(functionRequest(schema, FUNCTION_NAME)));
      return;
    }
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Session held = hibernateConfigurator.getSessionFactory().openSession()) {
      held.beginTransaction();
      lockShared(held, SchemaInfoDAO.class, id);
      // Returns before the holder commits, or times out and fails.
      executor
          .submit(() -> functionOperations.createFunction(functionRequest(schema, FUNCTION_NAME)))
          .get(20, TimeUnit.SECONDS);
      held.getTransaction().commit();
    } finally {
      executor.shutdownNow();
    }
    assertThat(countChildren(FunctionInfoDAO.class, "schemaId", id)).isEqualTo(1);
  }
}
