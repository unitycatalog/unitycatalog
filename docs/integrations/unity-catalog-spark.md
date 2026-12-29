# Unity Catalog Apache Spark™ Integration

This page explains how to create Unity Catalog tables with Apache Spark™.

[Apache Spark](http://spark.apache.org) is a multi-language engine for executing data engineering, data science, and
machine learning on single-node machines or clusters.

Integrating Apache Spark with Unity Catalog offers significant advantages over traditional catalog solutions.
Unity Catalog provides unified governance across both data and AI assets, fine-grained access control down to the
column level, automated data lineage tracking, and seamless interoperability with various lakehouse formats and
compute engines. It enables centralized metadata management, simplified data discovery, and enhanced security. The
credential vending capability of Unity Catalog is particularly noteworthy as it allows Apache Spark to securely access
data stored in Unity Catalog through a controlled mechanism.

- Neatly organizing data in tables and volumes in the Unity Catalog hierarchy makes it a lot easier to write Spark code.
- Make it easier to decouple business logic from file paths.
- Provides easy access to different file formats without end users needing to know how the data is stored.

!!! warning "Prerequisites"
    For Apache Spark and Delta Lake to work together with Unity Catalog, use
    **Apache Spark 4.0.x, 4.1.x, 4.2.x, or 4.3.x**, **Delta Lake 4.5.0 or later for Spark 4.1.x, 4.2.x and 4.3.x**
    (Spark 4.0.x needs **Delta Lake 4.4.x**, because Delta Lake 4.5.0 dropped Spark 4.0), and
    **Unity Catalog 0.6.0 or later** (0.8.0 or later for Spark 4.3.x).

    Starting with Unity Catalog 0.5.0, the Spark connector is published as separate Maven artifacts per Spark
    minor version. Pick the artifact that matches your Spark installation:

    | Spark version | UC Spark connector artifact | Delta Spark artifact |
    | --- | --- | --- |
    | Apache Spark 4.0.x | `io.unitycatalog:unitycatalog-spark_4.0_2.13` | `io.delta:delta-spark_4.0_2.13` |
    | Apache Spark 4.1.x | `io.unitycatalog:unitycatalog-spark_4.1_2.13` | `io.delta:delta-spark_4.1_2.13` |
    | Apache Spark 4.2.x | `io.unitycatalog:unitycatalog-spark_4.2_2.13` | `io.delta:delta-spark_4.2_2.13` |
    | Apache Spark 4.3.x | `io.unitycatalog:unitycatalog-spark_4.3_2.13` | `io.delta:delta-spark_4.3_2.13` |

    The Spark 4.2.x connector artifact is new in Unity Catalog 0.6.0. The Spark 4.3.x connector artifact is new in
    Unity Catalog 0.8.0.

!!! tip "SQL views and metric views"
    On Apache Spark 4.2 and later, the connector also supports Unity Catalog **SQL views** and
    **metric views** — the latter being reusable dimensions and measures defined over a source table
    or SQL query. `CREATE OR REPLACE VIEW` replaces an existing view in place, preserving its identity,
    owner, and grants, or creates it when it does not exist. The new definition, comment, and
    properties come entirely from the statement: without a `COMMENT`, an existing comment is
    replaced by an empty one, which Spark shows as none. The server stores an empty comment as sent,
    as its other update APIs do. A new definition also replaces the view's lineage; when the
    connector cannot derive the lineage from the query text, the view is stored with no
    dependencies, as on create. Replacing a view, or changing it with `ALTER VIEW`,
    requires `OWNER` or `MANAGE` on the view, its schema, or its catalog, with `USE_CATALOG` and
    `USE_SCHEMA` on the levels above it, or metastore ownership. It also requires a Unity Catalog
    server that supports view updates through `updateTable` (0.9.0 or later). See
    [Metric Views](../usage/metric-views.md).

## Download and Configure Unity Catalog for Apache Spark

The following steps are required to download and configure Unity Catalog for Apache Spark.

### Download Apache Spark

[Download](https://spark.apache.org/downloads.html) Apache Spark 4.0.x, 4.1.x, 4.2.x, or 4.3.x, or use one of the following commands.

=== "Spark 4.0.x"

    ```sh title="Download Apache Spark 4.0.1 using curl"
    curl -O https://archive.apache.org/dist/spark/spark-4.0.1/spark-4.0.1-bin-hadoop3.tgz
    tar xzf spark-4.0.1-bin-hadoop3.tgz
    ```

=== "Spark 4.1.x"

    ```sh title="Download Apache Spark 4.1.0 using curl"
    curl -O https://archive.apache.org/dist/spark/spark-4.1.0/spark-4.1.0-bin-hadoop3.tgz
    tar xzf spark-4.1.0-bin-hadoop3.tgz
    ```

=== "Spark 4.2.x"

    ```sh title="Download Apache Spark 4.2.0 using curl"
    curl -O https://archive.apache.org/dist/spark/spark-4.2.0/spark-4.2.0-bin-hadoop3.tgz
    tar xzf spark-4.2.0-bin-hadoop3.tgz
    ```

=== "Spark 4.3.x"

    ```sh title="Download Apache Spark 4.3.0 using curl"
    curl -O https://archive.apache.org/dist/spark/spark-4.3.0/spark-4.3.0-bin-hadoop3.tgz
    tar xzf spark-4.3.0-bin-hadoop3.tgz
    ```

### [Optional] Configure server properties for cloud storage

To have Unity Catalog work with cloud object storage as the storage location for tables, configure the
`etc/conf/server.properties` to add configuration:

=== "AWS S3"

    ```sh
    ## S3 Storage Config (Multiple configs can be added by incrementing the index)
    s3.bucketPath.0=<S3_BUCKET>
    s3.region.0=<S3_REGION>
    s3.awsRoleArn.0=<S3_ROLE>
    # Optional (If blank, it will use DefaultCredentialsProviderChain)
    s3.accessKey.0=<SECRET>
    ```

    Set the secret key in the `UC_S3_SECRETKEY_0` environment variable. Keeping `s3.secretKey.0` in
    `server.properties` is deprecated (see [Secrets](../server/configuration.md#secrets)).

=== "Azure ADLSgen2"

    ```sh
    ## ADLS Storage Config (Multiple configs can be added by incrementing the index)
    adls.storageAccountName.0=<ADLS_STORAGEACCOUNTNAME>
    adls.tenantId.0=<ADLS_TENANTID>
    adls.clientId.0=<ADLS_CLIENTID>
    ```

    Set the client secret in the `UC_ADLS_CLIENTSECRET_0` environment variable. Keeping `adls.clientSecret.0` in
    `server.properties` is deprecated (see [Secrets](../server/configuration.md#secrets)).

=== "Google Cloud Storage"

    ```sh
    ## GCS Storage Config (Multiple configs can be added by incrementing the index)
    gcs.bucketPath.0=<GCS_BUCKET>
    # Optional (If blank, it will use Default Application chain to find credentials)
    gcs.jsonKeyFilePath.0=/path/to/<SECRET>/gcp-key-uc-testing.json
    ```

### [Optional] Restart Unity Catalog Server

If the UC Server is already started, please restart it to account for the cloud storage server properties.

```sh
cd unitycatalog/
bin/start-uc-server
```

## Working with Unity Catalog Tables with Apache Spark and Delta Lake Locally

Let’s start running some Spark SQL queries in the Spark SQL shell (`bin/spark-sql`) or PySpark shell (`bin/pyspark`)
within the terminal of your Apache Spark installation against your local UC.

!!! warning "Java version for Spark 4.0.x and 4.1.x"
    Spark 4.0.x and 4.1.x bundle older Hadoop releases (before 3.4.3) that call `Subject.getSubject`, which throws
    `UnsupportedOperationException` on Java 25. Start those Spark shells with Java 17 or 21, even if the Unity Catalog
    server runs on Java 25. Spark 4.2.x and 4.3.x bundle Hadoop 3.5.0 and run on Java 25. This also applies to the cloud
    storage examples below.

You can run the code below to work with data stored in a Unity Catalog server. The examples use the preloaded
`unity` catalog; change `CATALOG_NAME` if you are using a different catalog.

=== "Spark SQL (Spark 4.0.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.0_2.13:4.4.1,io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "PySpark (Spark 4.0.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/pyspark --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.0_2.13:4.4.1,io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Spark SQL (Spark 4.1.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.1_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.1_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "PySpark (Spark 4.1.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/pyspark --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.1_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.1_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Spark SQL (Spark 4.2.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.2_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.2_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Spark SQL (Spark 4.3.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.3_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "PySpark (Spark 4.2.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/pyspark --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.2_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.2_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "PySpark (Spark 4.3.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/pyspark --name "local-uc-test" \
        --master "local[*]" \
        --packages "io.delta:delta-spark_4.3_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

!!! tip "Tip"
    Initially, this may take a few minutes to run to download the necessary dependencies. Afterwards, you can run some
    quick commands to see your UC assets within Spark SQL shell.

Notice the following packages (`--packages`) and configurations (`--conf`)

- `--packages` points to the version-matched `delta-spark` and `unitycatalog-spark` artifacts. Use the Spark 4.0.x,
  4.1.x, 4.2.x, or 4.3.x coordinates from the prerequisites table above.
- `spark.sql.catalog.spark_catalog` should be set to Delta's session catalog when working with Delta tables.
- `spark.sql.catalog.<catalog_name>.uri` points to your local development UC instance.
- `spark.sql.catalog.<catalog_name>.token` is the static bearer token. When the
  server has `server.authorization=disable` (the default), set this key to an
  empty string (`export UC_TOKEN=` as in the examples above). Do not omit both
  `token` and `auth.type`. Client auth types, empty tokens, and Hive JDBC /
  Beeline workarounds are documented in
  [Spark and Java client authentication types](../server/auth.md#spark-and-java-client-authentication-types).
  When authorization is enabled, set a real token; see [auth](../server/auth.md).
- `spark.sql.defaultCatalog=<catalog_name>` must be filled out to indicate the default catalog.

??? note "Three-part and two-part naming conventions"

    ![](https://cdn.prod.website-files.com/66954b344e907bd91f1c8027/66e2bafe16edde34db6395f2_AD_4nXdgqGKSeR2abf7zutk0fiALAs6vejg6EgUDgD_Ud9Xjy7nNkapMePCNH0zJw9Wv0uh6LYn7vlGYrRn4H74G9d0CouV0PWKsUTGkjfBKM5y4Br64B2P5Eapv97bCw0swV4pddsemaWU2zyYYlkKT6Ymxu2YO.png)

    As noted in [Unity Catalog 101](https://www.unitycatalog.io/blogs/unity-catalog-oss), UC has a three-part naming
    convention of [`catalog`].[`schema`].[`asset`]. In the following examples, you can use the three-part notation such
    as `SELECT * FROM <catalog_name>.default.marksheet;` or the two-part notation `SELECT * FROM default.marksheet;` as the
    `defaultCatalog` is already configured. A name without a schema, such as `SELECT * FROM marksheet;`, resolves to
    `<catalog_name>.default` unless a different schema was selected with `USE <schema_name>`. The default schema must
    exist. If it does not, create it with `CREATE SCHEMA <catalog_name>.default` or qualify the name. Be careful with
    unqualified writes: when the current schema is `default`, `DROP TABLE t` and `INSERT INTO t` act on
    `<catalog_name>.default.t`. `SELECT current_schema()` shows the current schema. `spark.catalog.listTables()` without
    arguments does not list the tables of `<catalog_name>.default`, even when it is the current schema. Pass the full
    namespace, as in `spark.catalog.listTables("<catalog_name>.default")`.

### [Optional] Running Spark SQL for Cloud Object Stores

If you would like to run this against cloud object storage, use the matching Spark and UC connector artifacts for
your Spark version, plus the cloud storage module that matches the Hadoop version bundled with Spark:

| Spark version | Bundled Hadoop | AWS S3 | Azure ADLSgen2 | Google Cloud Storage |
| --- | --- | --- | --- | --- |
| Apache Spark 4.0.x | 3.4.1 | `org.apache.hadoop:hadoop-aws:3.4.1` | `org.apache.hadoop:hadoop-azure:3.4.1` | `gcs-connector-4.0.10-shaded.jar` |
| Apache Spark 4.1.x | 3.4.2 | `org.apache.hadoop:hadoop-aws:3.4.2` | `org.apache.hadoop:hadoop-azure:3.4.2` | `gcs-connector-4.0.10-shaded.jar` |
| Apache Spark 4.2.x | 3.5.0 | `org.apache.hadoop:hadoop-aws:3.5.0` | `org.apache.hadoop:hadoop-azure:3.5.0` | `gcs-connector-4.0.10-shaded.jar` |
| Apache Spark 4.3.x | 3.5.0 | `org.apache.hadoop:hadoop-aws:3.5.0` | `org.apache.hadoop:hadoop-azure:3.5.0` | `gcs-connector-4.0.10-shaded.jar` |

`hadoop-azure` requires 3.4.1 or later (see [issue #1175](https://github.com/unitycatalog/unitycatalog/issues/1175)).
Every Spark version loads Google's Google Cloud Storage connector with `--jars`. Hadoop 3.4 has no GCS module of its own,
and the `hadoop-gcp` module in Hadoop 3.5 (Spark 4.2.x and 4.3.x) cannot use the access tokens Unity Catalog vends, so
these versions need Google's connector too, with the `fs.gs.impl` settings shown below.

=== "AWS S3 (Spark 4.0.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "s3-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-aws:3.4.1,io.delta:delta-spark_4.0_2.13:4.4.1,io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "AWS S3 (Spark 4.1.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "s3-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-aws:3.4.2,io.delta:delta-spark_4.1_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.1_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "AWS S3 (Spark 4.2.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "s3-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-aws:3.5.0,io.delta:delta-spark_4.2_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.2_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "AWS S3 (Spark 4.3.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "s3-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-aws:3.5.0,io.delta:delta-spark_4.3_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Azure ADLSgen2 (Spark 4.0.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "azure-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-azure:3.4.1,io.delta:delta-spark_4.0_2.13:4.4.1,io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Azure ADLSgen2 (Spark 4.1.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "azure-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-azure:3.4.2,io.delta:delta-spark_4.1_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.1_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Azure ADLSgen2 (Spark 4.2.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "azure-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-azure:3.5.0,io.delta:delta-spark_4.2_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.2_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Azure ADLSgen2 (Spark 4.3.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "azure-uc-test" \
        --master "local[*]" \
        --packages "org.apache.hadoop:hadoop-azure:3.5.0,io.delta:delta-spark_4.3_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Google Cloud Storage (Spark 4.0.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "gcs-uc-test" \
        --master "local[*]" \
        --jars "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/4.0.10/gcs-connector-4.0.10-shaded.jar" \
        --packages "io.delta:delta-spark_4.0_2.13:4.4.1,io.unitycatalog:unitycatalog-spark_4.0_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
        --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
        --conf "spark.hadoop.fs.gs.hierarchical.namespace.folders.enable=false" \
        --conf "spark.hadoop.fs.gs.implicit.dir.repair.enable=false" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Google Cloud Storage (Spark 4.1.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "gcs-uc-test" \
        --master "local[*]" \
        --jars "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/4.0.10/gcs-connector-4.0.10-shaded.jar" \
        --packages "io.delta:delta-spark_4.1_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.1_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
        --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
        --conf "spark.hadoop.fs.gs.hierarchical.namespace.folders.enable=false" \
        --conf "spark.hadoop.fs.gs.implicit.dir.repair.enable=false" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Google Cloud Storage (Spark 4.2.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "gcs-uc-test" \
        --master "local[*]" \
        --jars "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/4.0.10/gcs-connector-4.0.10-shaded.jar" \
        --packages "io.delta:delta-spark_4.2_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.2_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
        --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
        --conf "spark.hadoop.fs.gs.create.items.conflict.check.enable=false" \
        --conf "spark.hadoop.fs.gs.hierarchical.namespace.folders.enable=false" \
        --conf "spark.hadoop.fs.gs.implicit.dir.repair.enable=false" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

=== "Google Cloud Storage (Spark 4.3.x)"

    ```sh
    export CATALOG_NAME=unity
    export UC_URI=http://localhost:8080
    export UC_TOKEN=

    bin/spark-sql --name "gcs-uc-test" \
        --master "local[*]" \
        --jars "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/4.0.10/gcs-connector-4.0.10-shaded.jar" \
        --packages "io.delta:delta-spark_4.3_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0" \
        --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
        --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
        --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" \
        --conf "spark.hadoop.fs.AbstractFileSystem.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS" \
        --conf "spark.hadoop.fs.gs.create.items.conflict.check.enable=false" \
        --conf "spark.hadoop.fs.gs.hierarchical.namespace.folders.enable=false" \
        --conf "spark.hadoop.fs.gs.implicit.dir.repair.enable=false" \
        --conf "spark.sql.catalog.$CATALOG_NAME=io.unitycatalog.spark.UCSingleCatalog" \
        --conf "spark.sql.catalog.$CATALOG_NAME.uri=$UC_URI" \
        --conf "spark.sql.catalog.$CATALOG_NAME.token=$UC_TOKEN" \
        --conf "spark.sql.defaultCatalog=$CATALOG_NAME"
    ```

!!! note "Unity Catalog Spark connector before 0.8.0"
    Three settings of Google's connector touch more than the table's own folder, which the folder-scoped tokens Unity
    Catalog vends cannot do, so the call fails with `403`:

    - `fs.gs.hierarchical.namespace.folders.enable` reads the bucket's layout when a folder is deleted or renamed. The
      connector turns it on itself, on every Spark version. Parquet tables fail because their commit deletes folders;
      Delta tables do not.
    - `fs.gs.create.items.conflict.check.enable` reads every folder above a new file or folder. Hadoop 3.5 (Spark 4.2.x and 4.3.x)
      turns it on. Creating a table or writing to it fails.
    - `fs.gs.implicit.dir.repair.enable` looks up the parent folder after a folder is deleted. The connector turns it on
      itself, and it breaks `INSERT OVERWRITE` on parquet tables.

    From 0.8.0 Unity Catalog turns all three off itself, so the `--conf` lines for them in the commands above can be
    dropped. If your credentials are broad enough for those calls (for example on a hierarchical-namespace bucket), set
    one to `true` in your Spark config and the connector keeps your value. Hadoop 3.5's own `true` for the conflict check
    does not count as setting it, so if you relied on that default, set the key to `true` yourself. With the hierarchical namespace setting off,
    folder delete and rename on hierarchical-namespace buckets use the connector's non-native path; setting it to `true`
    needs credentials that cover the bucket.

## Querying cloud paths with Unity Catalog credentials

Registered catalog tables already receive vended credentials from `UCSingleCatalog.loadTable`. Spark SQL that names a
cloud URI directly never calls `loadTable`, so the session must also register the Unity Catalog Spark extension.

Add it on the same `spark.sql.extensions` line as Delta in the cloud examples above:

```properties
spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,io.unitycatalog.spark.UCSparkSessionExtensions
```

The session's current catalog must be a `UCSingleCatalog` (`spark.sql.defaultCatalog` in those examples, or `SET CATALOG`). Path credential vending is **off by default** so Unity Catalog does not override ambient Hadoop or instance-profile credentials. Enable it per catalog:

```properties
spark.sql.catalog.<catalog_name>.vendPathCredentials.enabled=true
```

```sql
-- Read (parquet, json, csv, orc, …)
SELECT * FROM parquet.`s3://my-bucket/path/to/data`;

-- Write
INSERT OVERWRITE DIRECTORY 's3://my-bucket/path/to/data' USING parquet
SELECT 1 AS i, 'a' AS s;
```

`s3://` and `s3a://` both work; Unity Catalog looks up the path as `s3://`. The same vending applies to `gs://`,
`abfs://`, and `abfss://`.

!!! note
    Path credential vending applies to **Spark SQL** `` format.`path` `` reads and `INSERT OVERWRITE DIRECTORY` only.
    `spark.read.parquet("s3://...")` and `DataFrameWriter` path saves do not go through this rule; use a registered
    table or ambient `spark.hadoop.fs.*` credentials.

    Bare `` delta.`s3://...` `` paths are skipped so they keep using ambient storage credentials. Catalog Delta tables
    are unchanged.

    If Unity Catalog cannot vend for a path (not managed by UC, or no permission), Spark falls back to ambient Hadoop
    credentials already configured on the session.

## Structured Streaming checkpoints

Unity Catalog vends credentials for the table's own folder, and Delta uses them for the data and commits it writes
there. The `checkpointLocation` of a streaming query is different: Spark writes its offsets and commit log there
itself, not through the table, so Unity Catalog vends nothing for it. The Spark session needs its own access to the
checkpoint location, for example a machine identity or an application default login (on GCS, also set
`spark.hadoop.fs.gs.auth.type=APPLICATION_DEFAULT`). Unity Catalog sets its own auth type for each table or path it
vends a token for, so that session-wide setting only applies to locations Unity Catalog does not vend for, such as the
checkpoint. The one exception is a table or path that gets several tokens while credential renewal is off
(`spark.sql.catalog.<name>.renewCredential.enabled=false`), which also uses the session-wide setting.

!!! warning
    Limit that login to the checkpoint location. If it can also read the table's storage, Spark can bypass the
    short-lived credentials Unity Catalog vends for the table.

## Using Spark SQL to query Unity Catalog schemas and tables

Let’s start by running some quick commands from the Spark SQL and pyspark shells.

The following `SHOW SCHEMA` shows the `default` schema that is included in the initial UC configuration.

=== "Spark SQL"

    ```sql
    -- Show schemas (output = default)
    SHOW SCHEMAS;

    -- Show tables
    SHOW TABLES IN default;
    ```

=== "PySpark"

    ```python
    # Show schemas (output = default)
    spark.sql("SHOW SCHEMAS").show()

    # Show tables
    spark.sql("SHOW TABLES IN default").show()
    ```

with the output similar to:

```console
+---------+-----------------+-----------+
|namespace|        tableName|isTemporary|
+---------+-----------------+-----------+
|  default|        marksheet|      false|
|  default|marksheet_uniform|      false|
|  default|          numbers|      false|
|  default|   user_countries|      false|
+---------+-----------------+-----------+
```

Let’s query the first five rows of the `marksheet` table.

=== "Spark SQL"

    ```sql
    SELECT * FROM default.marksheet LIMIT 5;
    ```

=== "PySpark"

    ```python
    spark.sql("SELECT * FROM default.marksheet LIMIT 5;").show()
    ```

With the output looking similar to the following.

```console
+---+----------+-----+
| id|      name|marks|
+---+----------+-----+
|  1|nWYHawtqUw|  930|
|  2|uvOzzthsLV|  166|
|  3|WIAehuXWkv|  170|
|  4|wYCSvnJKTo|  709|
|  5|VsslXsUIDZ|  993|
+---+----------+-----+
```

## Running CRUD Operations on a Unity Catalog Table

Let’s extend this example by executing various CRUD operations on our UC tables.

### Create New Schema

=== "Spark SQL"

    ```sql
    -- Create new schema
    CREATE SCHEMA demo;

    -- Should now show two schemas: default and demo
    SHOW SCHEMAS;
    ```

=== "PySpark"

    ```python
    # Create new schema
    spark.sql("CREATE SCHEMA demo")

    # Should now show two schemas: default and demo
    spark.sql("SHOW SCHEMAS").show()
    ```

### Create New Table

=== "Spark SQL"

    ```sql
    -- Create a new table
    CREATE TABLE demo.mytable (id INT, desc STRING)
    USING delta
    LOCATION '<LOCATION>';
    -- Example location:
    -- LOCATION '/tmp/tables/mytable';
    ```

=== "PySpark"

    ```python
    # Create a new table
    spark.sql("""
    CREATE TABLE demo.mytable (id INT, desc STRING)
    USING delta
    LOCATION '<LOCATION>'
    """)
    # Example location:
    # LOCATION '/tmp/tables/mytable'
    ```

In a partitioned table of a file-source format (Parquet, ORC, JSON, CSV, Avro or text), Spark puts the partition columns
after the other columns, in `PARTITIONED BY` order, as Spark's built-in catalog does. So `DESCRIBE TABLE` and `SELECT *`
list them last, and `INSERT INTO ... VALUES` without a column list takes the values in that order. Tables of other
formats, such as Delta and Iceberg, keep the declared order.
Unity Catalog itself keeps the declared column order, which is what the REST API and other engines see. For example, a
Parquet table created with columns `(a, p, b)` and `PARTITIONED BY (p)` lists `a, p, b` through the REST API and
`a, b, p` in Spark.

`CREATE OR REPLACE TABLE` and `REPLACE TABLE` with a `LOCATION` are not supported, because Unity Catalog can only
replace catalog-managed Delta tables and external tables cannot be replaced. `CREATE OR REPLACE TABLE` fails even when
the table does not exist yet, and Spark rejects `REPLACE TABLE` on a missing table before it reaches Unity Catalog. The
same applies to `createOrReplace()` and `replace()` on `df.writeTo(...)` with a `location` table property. Use
`CREATE TABLE ... LOCATION` to create a new external table, or drop the existing table first and then create it again.

### Insert New Rows into Table

=== "Spark SQL"

    ```sql
    -- Insert new rows
    INSERT INTO demo.mytable VALUES (1, "test 1");
    INSERT INTO demo.mytable VALUES (2, "test 2");
    INSERT INTO demo.mytable VALUES (3, "test 3");
    INSERT INTO demo.mytable VALUES (4, "test 4");

    -- Read table
    SELECT * FROM demo.mytable;
    ```

=== "PySpark"

    ```python
    # Insert new rows
    spark.sql("INSERT INTO demo.mytable VALUES (1, 'test 1')")
    spark.sql("INSERT INTO demo.mytable VALUES (2, 'test 2')")
    spark.sql("INSERT INTO demo.mytable VALUES (3, 'test 3')")
    spark.sql("INSERT INTO demo.mytable VALUES (4, 'test 4')")

    # Read table
    spark.sql("SELECT * FROM demo.mytable").show()
    ```

### Update Row in Table

=== "Spark SQL"

    ```sql
    -- Update row in table
    UPDATE demo.mytable SET id = 5 WHERE id = 4;
    ```

=== "PySpark"

    ```python
    # Update row in table
    spark.sql("UPDATE demo.mytable SET id = 5 WHERE id = 4")
    ```

### Delete Row from Table

=== "Spark SQL"

    ```sql
    -- Delete rows
    DELETE FROM demo.mytable WHERE id = 5;
    ```

=== "PySpark"

    ```python
    # Delete rows
    spark.sql("DELETE FROM demo.mytable WHERE id = 5")
    ```

### Merge `mytable` with `srctable`

Create Secondary Table

=== "Spark SQL"

    ```sql
    -- Create secondary table (we will use this as the source for merge)
    CREATE TABLE demo.srctable (id INT, desc STRING)
    USING delta
    LOCATION '<LOCATION>';
    -- Example location:
    -- LOCATION '/tmp/tables/srctable';

    -- Insert new rows
    INSERT INTO demo.srctable VALUES (3, "updated");
    INSERT INTO demo.srctable VALUES (4, "inserted");
    ```

=== "PySpark"

    ```python
    # Create secondary table (we will use this as the source for merge)
    spark.sql("""
    CREATE TABLE demo.srctable (id INT, desc STRING)
    USING delta
    LOCATION '<LOCATION>'
    """)
    # Example location:
    # LOCATION '/tmp/tables/srctable';

    # Insert new rows
    spark.sql("INSERT INTO demo.srctable VALUES (3, 'updated')")
    spark.sql("INSERT INTO demo.srctable VALUES (4, 'inserted')")
    ```

Merge Command

=== "Spark SQL"

    ```sql
    -- Merge
    MERGE INTO demo.mytable as target
    USING demo.srctable as source
        ON target.id = source.id
    WHEN MATCHED THEN
        UPDATE SET *
    WHEN NOT MATCHED THEN
        INSERT *
    ;

    -- Check results
    SELECT * FROM demo.mytable;
    ```

=== "PySpark"

    ```python
    # Merge
    spark.sql("""
    MERGE INTO demo.mytable AS target
    USING demo.srctable AS source
        ON target.id = source.id
    WHEN MATCHED THEN
        UPDATE SET *
    WHEN NOT MATCHED THEN
        INSERT *
    """)

    # Check results
    spark.sql("SELECT * FROM demo.mytable").show()
    ```

```console title="Merged Results"
3       updated
4       inserted
1       test 1
2       test 2
```

Rename Table

=== "Spark SQL"

    ```sql
    -- Rename a table within its schema
    ALTER TABLE demo.mytable RENAME TO demo.mytable_renamed;

    -- Check results
    SHOW TABLES IN demo;
    ```

=== "PySpark"

    ```python
    # Rename a table within its schema
    spark.sql("ALTER TABLE demo.mytable RENAME TO demo.mytable_renamed")

    # Check results
    spark.sql("SHOW TABLES IN demo").show()
    ```

!!! note
    A table can only be renamed within its catalog and schema. The rename only changes the table's
    name in UC: its ID, data, and storage location stay the same. On Spark 4.2 and later,
    `ALTER VIEW ... RENAME TO` renames a view the same way.

Rename Column

Use connector 0.9.0 or later for `RENAME COLUMN`; the 0.8.0 connector used in the setup commands
above rejects every column rename. The examples create their own table with column mapping enabled.

=== "Spark SQL"

    ```sql
    -- Create a table with column mapping, which Delta requires for a rename
    CREATE TABLE demo.rename_demo (name STRING, info STRUCT<first: STRING, last: STRING>)
    USING delta
    TBLPROPERTIES ('delta.columnMapping.mode' = 'name');

    -- Rename a top-level column
    ALTER TABLE demo.rename_demo RENAME COLUMN name TO full_name;

    -- Rename a field inside a struct column
    ALTER TABLE demo.rename_demo RENAME COLUMN info.first TO given;
    ```

=== "PySpark"

    ```python
    # Create a table with column mapping, which Delta requires for a rename
    spark.sql("""
        CREATE TABLE demo.rename_demo (name STRING, info STRUCT<first: STRING, last: STRING>)
        USING delta
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
    """)

    # Rename a top-level column
    spark.sql("ALTER TABLE demo.rename_demo RENAME COLUMN name TO full_name")

    # Rename a field inside a struct column
    spark.sql("ALTER TABLE demo.rename_demo RENAME COLUMN info.first TO given")
    ```

!!! note
    - Issue `RENAME COLUMN` as its own `ALTER TABLE` statement. A rename combined with any other
      change in one call is rejected before anything is committed.
    - The Delta table must have column mapping enabled (`delta.columnMapping.mode` set to `name`);
      Delta rejects the rename otherwise.
    - On a managed Delta table the new column names are also stored in UC, but only when the
      connector uses the Delta REST API (`deltaRestApi.enabled` is `true`, the default, with
      Delta 4.3.0 or later). Without it, the rename is rejected because it would leave the
      column names stored in UC out of step with the Delta log. The setting is read from the
      session when the rename runs, so changing it during a session takes effect for the next
      rename.
    - A managed table that got column mapping through the legacy path, before the Delta REST API
      was turned on, cannot be renamed through the Delta REST API: UC has no column mapping
      information for it, so the server rejects the rename as enabling column mapping and
      renaming in one request, and repeating `SET TBLPROPERTIES` does not change that. Create such
      a table with column mapping enabled while the Delta REST API is on.
    - A managed-table rename also fails while the table has a column of type `VOID`, because the
      server cannot read a schema that contains it.
    - External Delta tables do not store their columns in UC, so a rename changes the Delta log
      only and UC keeps the old column names.

Drop Table

=== "Spark SQL"

    ```sql

    -- Drop tables
    DROP TABLE demo.srctable;

    -- Check results
    SHOW TABLES IN default;
    ```

=== "PySpark"

    ```python
    # Drop tables
    spark.sql("DROP TABLE demo.srctable")

    # Check results
    spark.sql("SHOW TABLES IN default").show()
    ```

!!! warning
    Note, this action will only drop the table from UC, it will not remove the data from the file system

<!--
## Benefits of using Unity Catalog for Spark

> Rather the major reasons to focus on are
> - credential vending - no more need to configure a single set of s3/azure/gcs creds for all your tables in your spark app. UC will automatically provide creds for each table in each query.
> - governance and access control - admins can centrally control who has access to which tables

-->

<!--

## Create a managed Unity Catalog table with Spark

Let’s create a managed Unity Catalog table with Spark.

```python
df = spark.createDataFrame([
    (1, "socks"),
    (2, "chips"),
    (3, "air conditioner"),
    (4, "tea"),
], ["transaction_id", "item_name"])

df.write.format("parquet").saveAsTable("stores.us_east.transactions")
```

This table uses the three-level Unity Catalog namespacing: `catalog_name.schema_name.table_name`.

Confirm that we’re able to read the table:

```
spark.table("stores.us_east.transactions").show()
+--------------+---------------+
|transaction_id|      item_name|
+--------------+---------------+
|             1|          socks|
|             2|          chips|
|             3|air conditioner|
|             4|            tea|
+--------------+---------------+
```

Now, let’s create another managed table:

```python
voided = spark.createDataFrame([(1,), (4,)], ["transaction_id"])

voided.write.format("parquet").saveAsTable("stores.us_east.voided")
```

> we need to cover both parquet and delta

Here’s a visualization of the tables.

![UC Spark 1](../assets/images/uc_spark1.png)

Suppose the transactions table represents all the transactions, and the voided table contains the transactions that were subsequently canceled.  Compute all the non-voided transactions.

```python
transactions = spark.table("stores.us_east.transactions")
voided = spark.table("stores.us_east.voided")

transactions.join(
    voided,
    transactions.transaction_id == voided.transaction_id,
    "leftanti"
).show()
```

```
+--------------+---------------+
|transaction_id|      item_name|
+--------------+---------------+
|             2|          chips|
|             3|air conditioner|
+--------------+---------------+
```

Now, let’s look at how to create external Unity Catalog tables.

## Create an external Unity Catalog table with Spark

Here’s how to create an external Unity Catalog table with Spark:

```python
letters = spark.createDataFrame([
    (1, "a"),
    (2, "b"),
    (3, "c"),
], ["id", "letter"])

letters.write.format("parquet").saveAsTable("stores.whatever.letters", path="/tmp/letters")
```

When you manually specify the path, as in the example above, Spark creates an unmanaged table.

For a non-Delta external table, `OPTIONS (...)` such as a CSV `header` or `delimiter` are used when reading and
writing the table, while `TBLPROPERTIES (...)` and `COMMENT` are only metadata. Tables created outside Spark follow the
same rule through `option.`-prefixed properties; see [table create](../usage/cli.md#create-a-table) in the CLI docs.

Let’s look at a visualization of our current tables:

![UC Spark 2](../assets/images/uc_spark2.png)

See this page to learn more about the difference between external and managed Unity Catalog tables.

## Spark write data to path

> this section does not seem useful to UC. its not a general spark guide.. but spark uc integration guide

You can also use Spark to write data to a path and not make any Unity Catalog entries.

```python
people = spark.createDataFrame([
    (1, "li"),
    (2, "chung"),
], ["id", "first_name"])

people.write.format("parquet").save("/tmp/people")
```

As you can see in the example above, writing data with Spark doesn’t necessarily create a new entry in the Unity Catalog. This writes data to a path but doesn’t create any associated entries in the Unity Catalog, burdening the user with managing the credentials and access to the data themselves.

## Advantage of Unity Catalog for Spark

Unity Catalog has many advantages for Spark users.

**Decoupling data storage location from business logic**

> these reasons can be improved quite a bit.
> - Decoupling data storage location from business logic
>   - thats general reason for using any catalog including HMS. not specific to UC.
> - Making it easier to organize and find datasets
>   - does not quite help users who just want to use tables. this would be great once we have other assets within the UC spark integration, but we are not there yet.

You don’t want to hardcode file paths in your code because then the location of your data becomes coupled with your business logic.  Here’s an example of bad code:

```python
people = spark.read.format("parquet").load("/tmp/people")
...
```

This code would break if the location of the underlying data ever changes.

```python
people = spark.table("stores.us_east.people")
```

This allows for the underlying table to be moved without breaking the business logic.

**Making it easier to organize and find datasets**

When datasets are registered in Unity Catalog, you can use the CLI or UI to easily find all the data assets.  Let’s take a look at the Unity Catalog UI:

![UC Spark 3](../assets/images/uc_spark3.png)

We can easily see the schemas, tables, volumes, and functions that are registered in Unity Catalog!

**Allows for ergonomic implementations of common design patterns, like the Medallion architecture**

The Medallion architecture is a conceptual data organization framework that’s sometimes useful when building ETL pipelines, as described in [this blog post](https://delta.io/blog/delta-lake-medallion-architecture/).

Unity Catalog is a great way to organize data assets for pipelines that use the Medallion architecture.  You can create bronze, silzer, and gold schemas to clearly bucket the different data assets.

**Flexibility to use managed or external tables**

It’s easy to make either external or managed Unity Catalog tables with Spark.

If you want to manage the path yourself, you can use external tables.

If you want Unity Catalog to manage the paths, you can use managed tables.

In either case, Unity Catalog still allows for the decoupling of business logic and the underlying storage paths.

**Easy access to different types of data assets and file formats**

When you’re reading data from paths, you need to understand the underlying data storage format.  Here are a couple of examples:

```python
people = spark.read.format("parquet").load("/tmp/people")
countries = spark.read.format("csv").load("/tmp/countries")
```

Your business logic needs to know that the people dataset is stored in Parquet files and the countries dataset is stored in CSV files.

Unity Catalog provides a much better user experience because you don’t need to know how the underlying data is stored and can write code like this:

```python
people = spark.table("customers.us_east.people")
countries = spark.table("users.demographics.countries")
```
-->
