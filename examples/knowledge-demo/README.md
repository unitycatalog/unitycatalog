# Knowledge example

This example includes setup scripts, sample data, and wiki pages for trying domains, pages, snippets, and ontology export. See [WALKTHROUGH.md](WALKTHROUGH.md) for the complete workflow and [the repository README](../../README.md) for an overview. Inspect `run_demo.sh` before running it; its commands can start local services.

## Known gaps

The MySQL and PostgreSQL schema-effect files for this branch's migration steps after V32 have not been generated. The server refuses to start against those databases until matching effect files exist. H2 has separate effect files.

From the repository root, on a machine with the MySQL 8 and PostgreSQL 18 test databases available to the upstream test harness, generate all effect files with:

```sh
build/sbt updateSchemaDumps
```

The alias runs `MigrationStepRulesTest` with `UC_UPDATE_SCHEMA_EFFECTS=true` and selects H2, PostgreSQL 18, then MySQL 8. To generate for one database instead, use the matching command:

```sh
build/sbt 'set every Test / envVars := Map("UC_TEST_DATABASE" -> "POSTGRES_18", "UC_TEST_MIGRATION_CHECKS" -> "true", "UC_UPDATE_SCHEMA_EFFECTS" -> "true")' 'server/testOnly io.unitycatalog.server.migrate.MigrationStepRulesTest'
build/sbt 'set every Test / envVars := Map("UC_TEST_DATABASE" -> "MYSQL_8", "UC_TEST_MIGRATION_CHECKS" -> "true", "UC_UPDATE_SCHEMA_EFFECTS" -> "true")' 'server/testOnly io.unitycatalog.server.migrate.MigrationStepRulesTest'
```

Review the generated files and run the migration checks before deployment. The PostgreSQL domain primary-key name and the removal of per-column MySQL collations have not yet been verified on those engines. MySQL case-sensitive behavior depends on the database collation; follow the recommendation in [the deployment guide](../../docs/server/deployment.md). The MySQL test database also needs a `max_allowed_packet` large enough for the test payloads.

The optional agent evaluation uses an LLM agent through a CLI or an API, chosen by its flags.
