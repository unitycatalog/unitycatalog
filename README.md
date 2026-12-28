<img src="./docs/assets/images/uc-logo.png" width="600px" />

# Unity Catalog: Open, Multimodal Catalog for Data, AI & Context

Unity Catalog is the industry’s only universal governance and ontology platform for data, AI, and agents.

- **Unified catalog** for data and AI - Govern, audit and secure tabular data, unstructured assets, agents, MCPs and AI assets with a single interface.
- **Unity Ontology ([prototype](https://github.com/unitycatalog/unitycatalog/blob/ontology/docs/usage/ontology.md), coming in 1.0)** - An open, governed context layer for AI agents and people—combining curated business definitions (Pages), synced external knowledge (Snippets), Domains, RDF/OWL interchange, and a built-in MCP endpoint.
- **Open source API and implementation** - OpenAPI spec and OSS implementation (Apache 2.0 license). It is also compatible with Apache Hive's metastore API and Apache Iceberg's REST catalog API. Unity Catalog is currently a sandbox project with LF AI and Data Foundation (part of the Linux Foundation).
- **Multimodal interface supports any format, engine, and asset**
  - Multi-format support: It is extensible and supports Delta Lake, Apache Iceberg and Apache Hudi via UniForm, Apache Parquet, JSON, CSV, and many others.
  - Multi-engine support: With its open APIs, data cataloged in Unity can be read by many leading compute engines.
  - Multimodal: It supports all your data and AI assets, including tables, files, functions, AI models.

The current roadmap is available at [Unity Catalog Roadmap](roadmap.md).

![UC Hero Image](./docs/assets/images/uc-hero-with-ontology.png)

### Vibrant ecosystem

This is a community effort. Unity Catalog is supported by

- [Amazon Web Services](https://aws.amazon.com/)
- [Confluent](https://www.confluent.io/)
- [Daft (Eventual)](https://github.com/Eventual-Inc/Daft)
- [dbt Labs](https://www.getdbt.com/)
- [DuckDB](https://duckdblabs.com/)
- [Fivetran](https://www.fivetran.com/)
- [Google Cloud](https://cloud.google.com/)
- [Granica](https://granica.ai/)
- [Immuta](https://www.immuta.com/)
- [Informatica](https://www.informatica.com/)
- [Kuzu](https://www.kuzudb.com/)
- [LanceDB](https://lancedb.com/)
- [LangChain](https://www.langchain.com/)
- [LlamaIndex](https://www.llamaindex.ai/)
- [Microsoft Azure](https://azure.microsoft.com)
- [NVIDIA](https://www.nvidia.com/)
- [Onehouse](https://www.onehouse.ai/)
- [PuppyGraph](https://www.puppygraph.com/)
- [RisingWave](https://risingwave.com/)
- [Salesforce](https://www.salesforce.com/)
- [Starburst](https://www.starburst.io/)
- [StarRocks (CelerData)](https://celerdata.com/)
- [Spice AI](https://github.com/spiceai/spiceai)
- [Tecton](https://www.tecton.ai/)
- [Unstructured](https://unstructured.io/)

Unity Catalog is proud to be hosted by the LF AI & Data Foundation.

<a href="https://lfaidata.foundation/projects">
  <img src="./docs/assets/images/lfaidata-project-badge-sandbox-color.png" width="200px" />
</a>

## Unity Ontology

Unity Ontology is an open, governed context layer for every AI agent and data consumer—whether or not the underlying data lives in Unity Catalog. A prototype is available on the [`ontology` branch](https://github.com/unitycatalog/unitycatalog/tree/ontology), and Unity Ontology is coming in Unity Catalog 1.0.

- **Modeled knowledge (Pages & Typed Pages):** Curated, governed definitions of business concepts with a draft/publish review workflow. Typed pages model *Classes*, *Properties*, and *Relationships* mapped to tables and columns, with *RDF/OWL* import (Turtle, N-Triples, RDF/XML, JSON-LD) and Turtle/OWL export (Apache Ossie and OKF planned).
- **Learned knowledge (Snippets & Connectors):** Bite-sized knowledge synced from wikis, glossaries, and Markdown folders via extensible Python connectors (`ai/knowledge`), replaceable on each sync and promotable into curated Pages.
- **Domains & Access Control:** Tag-backed business domains with an interactive graph UI. Every page link and snippet returned to an agent is filtered to the Unity Catalog tables the caller is permitted to read.
- **Agent-ready via MCP:** Built-in Streamable HTTP MCP endpoint (`/api/2.1/unity-catalog/mcp/ontology`) exposing `ontology_search`, `ontology_get_asset_info`, `ontology_list_domains`, `ontology_create_page`, and `ontology_submit_feedback`.

<img src="https://raw.githubusercontent.com/unitycatalog/unitycatalog/ontology/docs/assets/images/ontology/ontology-tour.gif" width="600" alt="Browsing the demo's ontology-demo domain graph and a class page, opening the domain's pages, and viewing a snippet" />

See the [Unity Ontology guide](https://github.com/unitycatalog/unitycatalog/blob/ontology/docs/usage/ontology.md) for concepts, MCP setup, and API details, or run the [interactive demo](https://github.com/unitycatalog/unitycatalog/tree/ontology/examples/knowledge-demo) from the `ontology` branch.

## Quickstart - Hello UC!

Let's take Unity Catalog for spin. In this guide, we are going to do the following:

- In one terminal, run the UC server.
- In another terminal, we will explore the contents of the UC server using a CLI.
  An example project is provided to demonstrate how to use the UC SDK for various assets
  as well as provide a convenient way to explore the content of any UC server implementation.

> If you prefer to run Unity Catalog in Docker use `docker compose up`. See the [Docker Compose docs](./docs/docker_compose.md) for more details.

### Prerequisites

You have to ensure that your local environment has the following:

- Clone this repository.
- Ensure the `JAVA_HOME` environment variable your terminal is configured to point to JDK 17 or later (17, 21 and 25 are tested).
- Compile the project using `build/sbt package`

### Run the UC Server

In a terminal, in the cloned repository root directory, start the UC server.

```sh
bin/start-uc-server
```

For the remaining steps, continue in a different terminal.

### Operate on Delta tables with the CLI

Let's list the tables.

```sh
bin/uc table list --catalog unity --schema default
```

You should see a few tables. Some details are truncated because of the nested nature of the data.
To see all the content, you can add `--output jsonPretty` to any command.

Next, let's get the metadata of one of those tables.

```sh
bin/uc table get --full_name unity.default.numbers
```

You can see that it is a Delta table. Now, specifically for Delta tables, this CLI can
print a snippet of the contents of a Delta table (powered by the [Delta Kernel Java](https://delta.io/blog/delta-kernel/) project).
Let's try that.

```sh
bin/uc table read --full_name unity.default.numbers
```

### Operate on Delta tables with DuckDB

For operating on tables with DuckDB, you will have to [install it](https://duckdb.org/docs/installation/) (version 1.0).
Let's start DuckDB and install a couple of extensions. To start DuckDB, run the command `duckdb` in the terminal.
Then, in the DuckDB shell, run the following commands:

```sql
install uc_catalog from core_nightly;
load uc_catalog;
install delta;
load delta;
```

If you have installed these extensions before, you may have to run `update extensions` and restart DuckDB
for the following steps to work.

Now that we have DuckDB all set up, let's try connecting to UC by specifying a secret.

```sql
CREATE SECRET (
      TYPE UC,
      TOKEN 'not-used',
      ENDPOINT 'http://127.0.0.1:8080',
      AWS_REGION 'us-east-2'
 );
```

You should see it print a short table saying `Success` = `true`. Then we attach the `unity` catalog to DuckDB.

```sql
ATTACH 'unity' AS unity (TYPE UC_CATALOG);
```

Now we are ready to query. Try the following:

```sql
SHOW ALL TABLES;
SELECT * from unity.default.numbers;
```

You should see the tables listed and the contents of the `numbers` table printed.
To quit DuckDB, press `Ctrl`+`D` (if your platform supports it), press `Ctrl`+`C`, or use the `.exit` command in the DuckDB shell.

### Interact with the Unity Catalog UI

![UC UI](./docs/assets/images/uc-ui.png)

To use the Unity Catalog UI, start a new terminal and ensure you have already started the UC server (e.g., `./bin/start-uc-server`)

**Prerequisites**

- Node: https://nodejs.org/en/download/package-manager
- Bun: https://bun.com/docs/installation

**How to start the UI through bun**

```
cd /ui
bun install
bun run start
```

## CLI tutorial

You can interact with a Unity Catalog server to create and manage catalogs, schemas and tables,
operate on volumes and functions from the CLI, and much more.
See the [cli usage](docs/usage/cli.md) for more details.

## APIs and Compatibility

- Open API specification: See the [Unity Catalog Rest API](https://unitycatalog.io/docs/api/).
- Compatibility and stability: The APIs are currently evolving and should not be assumed to be stable.

## Building Unity Catalog

Unity Catalog is built using [sbt](https://www.scala-sbt.org/).

To build UC (incl. [Spark Integration](./connectors/spark) module), run the following command:

```sh
build/sbt clean package publishLocal
```

Refer to [sbt docs](https://www.scala-sbt.org/1.x/docs/) for more commands.

## Deployment

- To create a tarball that can be used to deploy the UC server or run the CLI, run the following:
  ```sh
  build/sbt createTarball
  ```
  This will create a tarball in the `target` directory. See the full [deployment guide](docs/server/deployment.md) for more details.

## Compiling and testing

- Install JDK 17 or later (17, 21 and 25 are tested) by whatever mechanism is appropriate for your system, and
  set that version to be the default Java version (e.g. via the env variable `JAVA_HOME`)
- To compile all the code without running tests, run the following:
  ```sh
  build/sbt clean compile
  ```
- To compile and execute tests, run the following. It runs the same tests as `build/sbt test`, split
  across parallel JVMs sized to the machine's CPUs and memory (see `dev/run-tests.py --help`):
  ```sh
  dev/run-tests.py
  ```
  To run on H2 the same tests as `build/sbt test`, and the `server`, `cli` and `spark` tests on PostgreSQL and MySQL too (these need Docker), in one sbt with one compile:
  ```sh
  dev/run-tests.py testAllDatabases
  ```
  On a weak machine, where the script picks only 1-2 JVMs, run the tests serially instead:
  ```sh
  build/sbt -J-Xmx2G clean test
  ```
- To execute tests with coverage, run the following:
  ```sh
  build/sbt -J-Xmx2G jacoco
  ```
- To update the API specification, just update the `api/all.yaml` and then run the following:
  ```sh
  build/sbt generate
  ```
  This will regenerate the OpenAPI data models in the UC server and data models + APIs in the client SDK.
- To format the code, run the following:
  ```sh
  build/sbt javafmtAll
  ```

## Setting up IDE

IntelliJ is the recommended IDE to use when developing Unity Catalog. The below steps outline how to add the project to IntelliJ:

1. Clone Unity Catalog into a local folder, such as `~/unitycatalog`.
2. Select `File` > `New Project` > `Project from Existing Sources...` and select `~/unitycatalog`.
3. Under `Import project from external model` select `sbt`. Click `Next`.
4. Click `Finish`.

Java code adheres to the [Google style](https://google.github.io/styleguide/javaguide.html), which `build/sbt javafmtAll` applies and CI checks with `build/sbt javafmtCheck` (main sources only; `javafmtCheckAll` also checks test sources).

The build uses [sbt-java-formatter](https://github.com/sbt/sbt-java-formatter) 0.13.1 with
`javafmtFormatterCompatibleJavaVersion := 17` (google-java-format **1.28.0**). Point IDE plugins
at that same GJF version; a newer plugin will fight `javafmtCheck`.

### Configuring Code Formatter for Eclipse/IntelliJ

Follow the instructions for [Eclipse](https://github.com/google/google-java-format#eclipse) or
[IntelliJ](https://github.com/google/google-java-format#intellij-android-studio-and-other-jetbrains-ides) to install the **google-java-format** plugin (note the required manual actions for IntelliJ).

### Using more recent JDKs

The build script [requires JDK 17 or later](./build.sbt). CI runs the tests on JDK 17, 21 and 25. The main Java
sources keep targeting Java 11 (the Java client and the connectors) and Java 17 (the server and the CLI), whichever JDK
builds them. For JDKs newer than 25, the [current sbt version](./project/build.properties) may impose an upper bound;
see the [JDK compatibility](https://docs.scala-lang.org/overviews/jdk-compatibility/overview.html) documentation.

### Serving the documentation with mkdocs

For an overview of how to contribute to the documentation, please see our introduction [here](./docs/README.md).
For the official documentation, please take a look at [https://docs.unitycatalog.io/](https://docs.unitycatalog.io/).

# Docker Builds

You can build a local version of the Unity Catalog Server or UI for local testing. All you need is Docker on your machine. In addition,
if you are working behind a corporate firewall, simply add the environment variable `MAVEN_PROXY_URL=https://maven-proxy.your-company.com` for the Unity Catalog server build, or `NPM_PROXY_URL=https://npm-proxy.your-company.com/` for the Unity Catalog UI build. If you don't need a proxy, you can safely still run the following commands without any variables set.

## Unity Catalog Server

```bash
docker build \
  --build-arg MAVEN_PROXY_URL="$MAVEN_PROXY_URL" \
  -t unitycatalog/unitycatalog:local \
  .
```

## Unity Catalog UI

```bash
docker build \
  --build-arg NPM_PROXY_URL="$NPM_PROXY_URL" \
  -t unitycatalog/unitycatalog-ui:local \
  ./ui
```
