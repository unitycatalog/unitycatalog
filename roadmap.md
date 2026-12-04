# Unity Catalog Roadmap

This document outlines the roadmap for the Unity Catalog project. As always,
features may move in/out of milestones pending available resources, priorities, and community discussions.

## Release priorities

### 0.9: Catalog interoperability, identity, and production operation

For 0.9, we plan to add Iceberg REST view lifecycle support, Azure storage credentials
and external locations, service principals, and Open Sharing server integration.
We also plan to improve external Delta table compatibility through the UC Delta APIs,
including schema and properties on create/load and metadata updates without a data commit.
Production work focuses on concurrency and uniqueness safeguards, safe database upgrades,
and hardening the new console's deployment and CI.

Object tags on catalogs, schemas, and tables, and reference lineage integration with
OpenLineage and DataHub are proposed for 0.9. These integrations do not imply native
row filtering, column masking, or automatic table and column lineage.

### 0.8 release baseline

The upcoming 0.8 release focuses on S3-compatible external locations and credential vending,
ownership transfer, expanded privileges (BROWSE, MANAGE, READ METADATA, WRITE VOLUME,
and CREATE MODEL VERSION), pluggable catalog authorization with OPA, an experimental
catalog UI, versioned database schema upgrades, and server-side storage credential caching.
S3-compatible providers with STS support can return scoped, short-lived credentials;
static-key configurations remain available for providers without STS.

The 0.8 plan also includes GCP credential objects and vending, group management and
grants, and modular OIDC integration. Iceberg REST views are planned for 0.9.

### Beyond 0.9

Longer-term plans include Hive Metastore bulk migration tooling, broader table
registration APIs, and validation of multi-instance operation, recovery, and scale.
Other unassigned and exploratory features remain in the matrix below.

> **Note:** The projected roadmap is tentative and may change. The 0.8 baseline describes release scope under preparation, not a published release. For details of what shipped in each release, see the [Unity Catalog release notes](https://github.com/unitycatalog/unitycatalog/releases).

## Full roadmap

The matrix is cumulative. ✅ marks included scope in historical releases and planned
scope in future releases, — scope outside that release, and ❓ proposed or exploratory
scope. Releases through 0.5 are consolidated. The 0.8 column describes the upcoming
release; 0.9 is planned, and Beyond 0.9 retains later plans and unassigned features.

<table>
  <tr>
    <td><b>Feature</b></td>
    <td><b>Area</b></td>
    <td><b>Through v0.5</b></td>
    <td><b>v0.6</b></td>
    <td><b>v0.7</b></td>
    <td><b>v0.8 (upcoming)</b></td>
    <td><b>v0.9 (planned)</b></td>
    <td><b>Beyond 0.9</b></td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Core</td>
  </tr>
  <tr>
    <td>Catalog</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Schema</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Managed location in catalog</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Managed location in schema</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Credential</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>External Location</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>AWS storage</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>GCP storage credentials and external locations</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Azure storage credentials and external locations</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Multi-tenancy</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>S3-compatible storage</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Refreshed catalog UI (experimental)</td>
    <td>UI</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Identity &amp; Authentication</td>
  </tr>
  <tr>
    <td>Local identity management (user)</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Group management</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Support for Machine identities (SPs)</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>SCIM user provisioning</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>SCIM group provisioning</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>OAuth/OIDC for Users</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Pluggable OIDC providers (Okta, Entra ID, proxy passthrough)</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>OAuth/OIDC for Services</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>OAuth client-side support</td>
    <td>Spark integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>SAML authentication support</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Access Control &amp; Governance</td>
  </tr>
  <tr>
    <td>Support for change of ownership</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>MODIFY and core CREATE_* privileges</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>BROWSE</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Expanded privileges</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Temporary credential vending for tables</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Temporary credential vending for volumes</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Temporary credential vending for models</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Basic grants</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Pluggable authorization / OPA</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Object tags</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Auditing</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>SQL DCL changes</td>
    <td>Spark Integration</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>RBAC</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Row level filters</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Column level masks</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>ABAC</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Lineage integration with OpenLineage</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Production operation and migration</td>
  </tr>
  <tr>
    <td>Monitoring and Telemetry</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center" bgcolor="green">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Database schema upgrades</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Change events</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Server-side storage credential caching</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Server-side FileIO caching</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Driver-side credential caching across queries</td>
    <td>Hadoop / Spark integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Managed tables and volumes lifecycle</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center" bgcolor="green">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Production operation and upgrade validation</td>
    <td>Server / deployment</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Concurrency and uniqueness safeguards</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Hive Metastore bulk migration tooling</td>
    <td>Migration tooling</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Tables</td>
  </tr>
  <tr>
    <td rowspan="3">External table reads &amp; writes</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Spark integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Delta integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>External Delta table metadata through the UC Delta APIs</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Unregister managed Iceberg tables without deleting data</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Register/unregister APIs for tables</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td rowspan="2">Managed Delta table reads</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Delta+Spark integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td rowspan="3">Managed Delta tables creates+writes with catalog-managed commits</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Delta-Spark integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Delta Kernel integration</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td rowspan="2">Delta Uniform tables with read as Iceberg via Iceberg REST API</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Delta integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Iceberg tables with create+read+write</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center" bgcolor="green">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Multi-engine data types for column definitions</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Streaming tables</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Shallow clones</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Views</td>
  </tr>
  <tr>
    <td>Basic Spark SQL flavor views</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center" bgcolor="green">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Multi-dialect views</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Iceberg view support</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Materialized views</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Metric views</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center" bgcolor="green">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Non-tabular and AI assets</td>
  </tr>
  <tr>
    <td>Skills</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td rowspan="3">Functions (SQL UDFs, Python UDFs)</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>ML integrations with advanced python SDK</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Spark integration</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Multi-engine functions (SQL)</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Remote functions</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td rowspan="2">External volumes</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Spark integration</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td rowspan="2">Managed volumes</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Spark integration</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td rowspan="3">Models and model versions</td>
    <td>API + Server</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>MLflow integration</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Spark integration</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Features tables</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Data monitors</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Sharing</td>
  </tr>
  <tr>
    <td>Open Sharing</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Shares</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Recipients</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td>Providers</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">✅</td>
  </tr>
  <tr>
    <td colspan="8" bgcolor="grey" align="center">Federation</td>
  </tr>
  <tr>
    <td>Connections</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Foreign objects (catalogs, schemas, tables)</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
  <tr>
    <td>Support for different data sources: JDBC, Iceberg REST, HMS</td>
    <td>API + Server</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">—</td>
    <td align="center">❓</td>
  </tr>
</table>
