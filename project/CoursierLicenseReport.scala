/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.net.URL

import sbt._
import sbt.Keys._
import sbtlicensereport.SbtLicenseReport
import sbtlicensereport.SbtLicenseReport.autoImport._
import sbtlicensereport.license.{DepLicense, DepModuleInfo, LicenseCategory, LicenseInfo, LicenseReport}

import scala.util.Try

/**
 * Replaces `sbt-license-report`'s Ivy-based `updateLicenses` with a Coursier-backed implementation.
 *
 * `sbt-license-report` calls legacy Apache Ivy (`Ivy.resolve`) serially across every subproject,
 * bypassing sbt's Coursier cache and issuing thousands of sequential HTTP requests to Maven
 * Central. Reading `update.value` reuses sbt's parallel Coursier resolution and cache while
 * keeping `licenseCheck`, `licenseOverrides`, `licenseDepExclusions`, and `licenseCheckAllow`
 * unchanged.
 */
object CoursierLicenseReport extends AutoPlugin {

  override def requires: Plugins = SbtLicenseReport
  override def trigger: PluginTrigger = allRequirements

  override lazy val projectSettings: Seq[Setting[_]] = Seq(
    updateLicenses := {
      buildReport(
        report = update.value,
        configs = licenseConfigurations.value,
        categories = licenseSelection.value,
        overrides = licenseOverrides.value.lift,
        exclusions = licenseDepExclusions.value.lift,
        originating = DepModuleInfo(organization.value, name.value, version.value),
        projectName = name.value
      )
    }
  )

  def buildReport(
      report: UpdateReport,
      configs: Set[String],
      categories: Seq[LicenseCategory],
      overrides: DepModuleInfo => Option[LicenseInfo],
      exclusions: DepModuleInfo => Option[Boolean],
      originating: DepModuleInfo,
      projectName: String
  ): LicenseReport = {
    val byModule = scala.collection.mutable.LinkedHashMap.empty[DepModuleInfo, DepLicense]
    for (configName <- configs.toSeq.sorted) {
      val configReport = report.configuration(ConfigRef(configName)).getOrElse {
        sys.error(
          s"Configuration '$configName' not found in update report for $projectName. " +
            s"Available configurations: ${report.configurations.map(_.configuration.name).mkString(", ")}"
        )
      }
      for (moduleReport <- configReport.modules if !moduleReport.evicted) {
        val m = moduleReport.module
        val dep = DepModuleInfo(m.organization, m.name, m.revision)
        if (!exclusions(dep).contains(true)) {
          byModule.get(dep) match {
            case Some(existing) =>
              byModule.update(dep, existing.copy(configs = existing.configs + configName))
            case None =>
              val license = overrides(dep).getOrElse(pickLicense(categories, moduleReport.licenses))
              val homepage = moduleReport.homepage.flatMap(h => Try(new URL(h)).toOption)
              byModule.update(dep, DepLicense(dep, license, homepage, Set(configName), originating))
          }
        }
      }
    }

    // sbt-license-report 1.6.1 does not read LicenseReport.orig in licenseCheck or
    // dumpLicenseReport. Re-verify this if sbt-license-report is bumped in project/plugins.sbt.
    LicenseReport(byModule.values.toSeq, /* orig = */ null)
  }

  def pickLicense(
      categories: Seq[LicenseCategory],
      licenses: Seq[(String, Option[String])]
  ): LicenseInfo = {
    if (licenses.isEmpty) {
      LicenseInfo(LicenseCategory.NoneSpecified, "", "")
    } else {
      val matched = for {
        category <- categories.view
        (rawName, urlOpt) <- licenses
        name = Option(rawName).getOrElse("")
        if category.unapply(name)
      } yield LicenseInfo(category, name, urlOpt.getOrElse(""))

      matched.headOption.getOrElse {
        val (rawName, urlOpt) = licenses.head
        LicenseInfo(LicenseCategory.Unrecognized, Option(rawName).getOrElse(""), urlOpt.getOrElse(""))
      }
    }
  }
}
