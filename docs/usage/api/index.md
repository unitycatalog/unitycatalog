# Unity Catalog REST API Documentation

This section provides detailed information on how to interact with the Unity Catalog programmatically using the REST API.

## Overview

The Unity Catalog REST API allows you to manage and interact with Unity Catalog resources, such as:

- Catalogs
- Schemas
- Tables
- Volumes
- Models
- Functions

Unity Catalog 0.5.0 also adds a dedicated [UC Delta API](delta.md) for catalog-managed Delta tables, credential vending,
and commit operations.

The [UC Iceberg REST API](iceberg.md) serves an Apache Iceberg REST catalog, so Iceberg clients such as Spark, Trino
and PyIceberg can work with Unity Catalog tables.

Each subsection shows how to use the REST API with the corresponding type of asset.

## Getting Started

To begin using the Unity Catalog REST API, ensure you have the following:

1. **Setup**: Install CURL or a library like `requests` (Python) to send HTTP requests.
2. **Base URL**: Use the appropriate endpoint for your environment.
3. **API Reference**: Familiarize yourself with the available endpoints and their usage using the [API Reference](https://github.com/unitycatalog/unitycatalog/tree/main/api)

## Naming rules

These rules apply to the names of new or renamed catalogs, schemas, tables, volumes, functions, registered models,
credentials and external locations. Objects that already exist keep their names.

- A name cannot contain a period, a space, a forward slash (`/`) or an ASCII control character, such as a tab or a
  newline. Other characters are accepted, for example `$`, `#`, `%`, `:` and `ü`.
- A name must be valid Unicode.
- A name has 1 to 255 characters, counted in UTF-16 code units. A character outside the Basic Multilingual Plane, such
  as an emoji, counts as two.

URL-encode each name in a request path. For example, request the table `issue#1` as
`/tables/unity.default.issue%231`. An unencoded `#` or `?` ends the path, and the server rejects an unencoded `;` with
HTTP 400. The SDKs and the CLI encode names for you.

A proxy in front of the server may limit the length of the request line. The full name of a table can take about 7 KB
when it is encoded.

In Spark SQL, put a name with special characters in backticks. Delta Lake 4.4.1 cannot create a managed table whose name
contains `:`, such as `` `team:blue` ``; an external table can have such a name.

## Feedback

If you encounter any issues or have suggestions, please create an issue.
We welcome contributions to the REST API functionality as PRs.
