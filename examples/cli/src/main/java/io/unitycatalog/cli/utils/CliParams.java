package io.unitycatalog.cli.utils;

public enum CliParams {
  IDENTITY_TOKEN("identity_token", "Identity token to authorize", "identityToken"),
  NAME("name", "The name of the entity.", "name"),
  SCHEMA_NAME("schema", "The name of the schema.", "schema_name"),
  CATALOG_NAME("catalog", "The name of the catalog.", "catalog_name"),
  MODEL_NAME("model_name", "The name of the registered model.", "model_name"),
  RUN_ID("run_id", "The run id that generated a model version.", "run_id"),
  SOURCE("source", "The URI location of the source artifacts for the model version.", "source"),
  PROPERTIES(
      "properties",
      "The properties of the entity. Need to be in json format. For example: \"{\"key1\":"
          + " \"value1\", \"key2\": \"value2\"}\".",
      "properties"),
  FULL_NAME(
      "full_name",
      "The full name in the format catalog_name.schema_name for schema, or"
          + " catalog_name.schema_name.table_name for table/function/volume",
      "full_name"),
  STORAGE_LOCATION(
      "storage_location",
      "The storage location associated with the table. Need to be specified for external tables.",
      "storage_location"),
  MAX_RESULTS(
      "max_results",
      "The maximum number of results to return. For a list command, this is the total across all"
          + " pages, and 0 means no limit. For table read, this is the number of rows (default"
          + " 100).",
      "max_results"),
  PAGE_TOKEN("page_token", "Opaque token of the page to start listing from.", "page_token"),
  TABLE_TYPE(
      "table_type",
      "The type of the table. Supported values are MANAGED and EXTERNAL. For create table only"
          + " EXTERNAL tables are supported in this CLI example.",
      "table_type"),
  DATA_SOURCE_FORMAT(
      "format",
      "The format of the data source. Supported values are DELTA, PARQUET, ORC, JSON, CSV, AVRO and"
          + " TEXT. For DELTA, table create writes a Delta log at the storage location unless one"
          + " is already there. For other formats, it only registers the table.",
      "data_source_format"),
  COLUMNS(
      "columns",
      "The columns of the table. Each column spec should be in the sql-like format  \"column_name"
          + " column_data_type\".Supported data types are BOOLEAN, BYTE, SHORT, INT, LONG, FLOAT,"
          + " DOUBLE, DATE, TIMESTAMP, TIMESTAMP_NTZ, STRING, BINARY, DECIMAL(p,s),"
          + " GEOMETRY[(crs)], GEOGRAPHY[(crs[, algorithm])]. A bare DECIMAL means DECIMAL(10,0)."
          + " Multiple columns should be separated by a comma. For example: \"id INT, price"
          + " DECIMAL(10,2)\".",
      "columns"),
  VOLUME_TYPE(
      "volume_type",
      "The type of the volume. Supported values are MANAGED and EXTERNAL.",
      "volume_type"),
  NEW_NAME("new_name", "The new name of the entity.", "new_name"),
  INPUT_PARAMS("input_params", "The input parameters of the function", "input_params"),
  DATA_TYPE("data_type", "The data type of the function", "data_type"),
  PATH("path", "Path inside a volume", "path"),
  ROUTINE_DEFINITION("def", "The routine definition of the function", "routine_definition"),
  LANGUAGE("language", "The language of the function", "external_language"),
  COMMENT("comment", "Comment/Description of the entity.", "comment"),
  SERVER("server", "UC Server to connect to. Default is reference server.", "server"),
  AUTH_TOKEN("auth_token", "PAT token to authorize uc requests.", "auth_token"),
  OUTPUT(
      "output",
      "To indicate CLI output format preference. Supported values are json and jsonPretty.",
      "output"),
  VERSION("version", "Version number of a registered model entity.", "version"),
  FORCE("force", "To force the operation even if it would otherwise be refused", "force"),
  SECURABLE_TYPE("securable_type", "The type of the securable", "securable_type"),
  PRINCIPAL(
      "principal",
      "The principal (a user's email) whose permissions are changed or listed",
      "principal"),
  PRIVILEGE("privilege", "The privilege to grant or revoke", "privilege"),
  ID("id", "The unique id of the user", "id"),
  EXTERNAL_ID("external_id", "The identity provider's id for the user", "externalId"),
  EMAIL("email", "The email address for the user", "email"),
  FILTER("filter", "Query by which the results have to be filtered", "filter"),
  START_INDEX(
      "start_index", "Specifies the index (starting at 1) of the first result.", "startIndex"),
  COUNT("count", "Desired number of results per page", "count"),
  URL("url", "The URL/path of the external location (e.g., s3://bucket/path)", "url"),
  CREDENTIAL_NAME("credential_name", "The name of the storage credential", "credential_name"),
  AWS_IAM_ROLE_ARN(
      "aws_iam_role_arn", "The ARN of the AWS IAM role for credential", "aws_iam_role_arn"),
  ENDPOINT(
      "endpoint",
      "The S3 API endpoint of the S3-compatible storage of the external location; a location with"
          + " an s3_compatible_access_key credential has one, and other locations have none",
      "endpoint"),
  PATH_STYLE_ACCESS(
      "path_style_access",
      "Whether requests to the endpoint of the external location are path-style (true) rather than"
          + " virtual-hosted (false, the default)",
      "path_style_access"),
  S3_ACCESS_KEY_ID(
      "s3_access_key_id", "The access key id for S3-compatible storage", "s3_access_key_id"),
  S3_SECRET_ACCESS_KEY(
      "s3_secret_access_key",
      "The secret access key paired with s3_access_key_id",
      "s3_secret_access_key"),
  S3_STS_ENDPOINT(
      "s3_sts_endpoint",
      "The STS endpoint to assume s3_role_arn at; defaults to the endpoint of the external"
          + " location",
      "s3_sts_endpoint"),
  S3_ROLE_ARN(
      "s3_role_arn",
      "The ARN of the role to assume, for example arn:aws:iam:::role/uc-tables; storage that"
          + " ignores the role, such as MinIO, still needs an ARN-shaped value",
      "s3_role_arn"),
  GCP_SERVICE_ACCOUNT_KEY_FILE(
      "gcp_service_account_key_file",
      "The JSON key file of the Google Cloud service account of a gcp_service_account_key"
          + " credential",
      "gcp_service_account_key_file"),
  GCP_SERVER_IDENTITY(
      "gcp_server_identity",
      "Use the Unity Catalog server's own Google Cloud Application Default Credentials",
      "gcp_server_identity",
      /* hasArg= */ false),
  STORAGE_ROOT(
      "storage_root",
      "The storage root URL for managed tables/volumes within the catalog or schema.",
      "storage_root");
  private final String value;
  private final String helpMessage;
  private final String serverParam;
  private final boolean hasArg;

  CliParams(String value, String helpMessage, String serverParam) {
    this(value, helpMessage, serverParam, /* hasArg= */ true);
  }

  CliParams(String value, String helpMessage, String serverParam, boolean hasArg) {
    this.value = value;
    this.helpMessage = helpMessage;
    this.serverParam = serverParam;
    this.hasArg = hasArg;
  }

  public String val() {
    return value;
  }

  public String getHelpMessage() {
    return helpMessage;
  }

  public String getServerParam() {
    return serverParam;
  }

  public boolean hasArg() {
    return hasArg;
  }

  public static CliParams fromString(String text) {
    for (CliParams cliParam : CliParams.values()) {
      if (cliParam.value.equalsIgnoreCase(text)) {
        return cliParam;
      }
    }
    throw new IllegalArgumentException("No enum constant for value: " + text);
  }

  @Override
  public String toString() {
    return value;
  }
}
