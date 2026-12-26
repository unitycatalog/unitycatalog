/*
 * Copyright (2020-present) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0

 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

addSbtPlugin("com.github.sbt" % "sbt-release" % "1.1.0")

addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.1.2")

addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.2.0")

addSbtPlugin("org.xerial.sbt" % "sbt-sonatype" % "3.11.3")

addSbtPlugin("net.aichler" % "sbt-jupiter-interface" % "0.11.1")

// clients/python/build/templates/asyncio/rest.mustache backports a Python template from 7.11.0. Upgrading
// this plugin is tracked in https://github.com/unitycatalog/unitycatalog/issues/2026.
// api_client.mustache, model_enum.mustache and model_generic.mustache in clients/python/build/templates are
// modified copies of this version's templates and must be re-synced from the new version whenever this plugin
// is upgraded.
addSbtPlugin("org.openapitools" % "sbt-openapi-generator" % "7.9.0")

addSbtPlugin("com.github.sbt" % "sbt-license-report" % "1.6.1")

// Java 17 uses google-java-format 1.28.0 (see build.sbt).
addSbtPlugin("com.github.sbt" % "sbt-java-formatter" % "0.13.1")

addSbtPlugin("software.purpledragon" % "sbt-checkstyle-plugin" % "4.0.1")
// By default, sbt-checkstyle-plugin uses checkstyle version 6.15, but we should set it to use the
// same version as Spark
dependencyOverrides += "com.puppycrawl.tools" % "checkstyle" % "9.3"

addSbtPlugin("com.github.sbt" % "sbt-jacoco" % "3.8.0")
