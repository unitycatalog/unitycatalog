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
      val report = update.value
      val configs = licenseConfigurations.value
      val categories = licenseSelection.value
      val overrides = licenseOverrides.value.lift
      val exclusions = licenseDepExclusions.value.lift
      val originating = DepModuleInfo(organization.value, name.value, version.value)

      val byModule = scala.collection.mutable.LinkedHashMap.empty[DepModuleInfo, DepLicense]
      for {
        configName <- configs.toSeq.sorted
        configReport <- report.configuration(ConfigRef(configName)).toSeq
        moduleReport <- configReport.modules if !moduleReport.evicted
      } {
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

      LicenseReport(byModule.values.toSeq, /* orig = */ null)
    }
  )

  private def pickLicense(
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
