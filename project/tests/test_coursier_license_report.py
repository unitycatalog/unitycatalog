#!/usr/bin/env python3
"""Verify CoursierLicenseReport selection, exclusions, and missing-config failures."""

import subprocess
from pathlib import Path

UC_ROOT = Path(__file__).resolve().parents[2]


def run_sbt(*args: str) -> subprocess.CompletedProcess:
    command = [str(UC_ROOT / "build/sbt"), "-no-colors", "-batch", *args]
    return subprocess.run(
        command,
        cwd=UC_ROOT,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )


def verify_pick_license_and_build_report() -> None:
    """Exercise allowed, disallowed, dual-licensed, excluded, and missing-config cases."""
    scala_check = """
import sbt.librarymanagement._
import sbtlicensereport.license._

val categories = LicenseCategory.all
val allowed = Seq(
  LicenseCategory.Apache,
  LicenseCategory.BSD,
  LicenseCategory.MIT,
  LicenseCategory.Mozilla,
  LicenseCategory.EPL,
  LicenseCategory.CDDL,
  LicenseCategory.PublicDomain
)

def mod(org: String, name: String, licenses: Vector[(String, Option[String])], evicted: Boolean = false) =
  ModuleReport(ModuleID(org, name, "1.0.0"), Vector.empty, Vector.empty)
    .withLicenses(licenses)
    .withEvicted(evicted)

val allowedMod = mod("org.example", "allowed-lib", Vector("Apache-2.0" -> Some("https://apache.org")))
val disallowedMod = mod("org.example", "gpl-lib", Vector("GPL-3.0" -> Some("https://gnu.org")))
val dualMod = mod(
  "org.example",
  "dual-lib",
  Vector("GPL-2.0" -> Some("https://gnu.org"), "Apache-2.0" -> Some("https://apache.org"))
)
val excludedMod = mod("org.example", "excluded-gpl", Vector("LGPL-2.1" -> Some("https://gnu.org")))
val evictedGpl = mod("org.example", "evicted-gpl", Vector("GPL-3.0" -> None), evicted = true)

val cfgReport = ConfigurationReport(
  ConfigRef("compile"),
  Vector(allowedMod, disallowedMod, dualMod, excludedMod, evictedGpl),
  Vector.empty
)
val updateReport = UpdateReport(new java.io.File("."), Vector(cfgReport), UpdateStats(0, 0, 0, false), Map.empty)
val originating = DepModuleInfo("io.unitycatalog", "test", "1.0.0")

val report = CoursierLicenseReport.buildReport(
  report = updateReport,
  configs = Set("compile"),
  categories = categories,
  overrides = _ => None,
  exclusions = {
    case DepModuleInfo("org.example", "excluded-gpl", _) => Some(true)
    case _ => None
  },
  originating = originating,
  projectName = "test-project"
)

val byName = report.licenses.map(d => d.module.name -> d.license.category).toMap
assert(byName == Map(
  "allowed-lib" -> LicenseCategory.Apache,
  "gpl-lib" -> LicenseCategory.GPL,
  "dual-lib" -> LicenseCategory.Apache
), s"Unexpected report entries: $byName")

// Allowed + dual-licensed + excluded pass when the disallowed dep is absent.
val passReport = report.licenses.filterNot(_.module.name == "gpl-lib")
LicenseReport.checkLicenses(passReport, PartialFunction.empty, allowed, sbt.util.Logger.Null)

// Disallowed GPL dependency must fail checkLicenses.
val failedOnGpl = try {
  LicenseReport.checkLicenses(report.licenses, PartialFunction.empty, allowed, sbt.util.Logger.Null)
  false
} catch {
  case _: RuntimeException => true
}
assert(failedOnGpl, "Expected checkLicenses to fail on GPL dependency")

// NoneSpecified and Unrecognized fallbacks.
assert(CoursierLicenseReport.pickLicense(categories, Seq.empty).category == LicenseCategory.NoneSpecified)
assert(CoursierLicenseReport.pickLicense(categories, Seq("Custom-Unknown" -> None)).category == LicenseCategory.Unrecognized)

// Missing configuration must fail loudly.
val failedOnMissingConfig = try {
  CoursierLicenseReport.buildReport(
    report = updateReport,
    configs = Set("nonexistent"),
    categories = categories,
    overrides = _ => None,
    exclusions = _ => None,
    originating = originating,
    projectName = "test-project"
  )
  false
} catch {
  case e: RuntimeException if e.getMessage.contains("Configuration 'nonexistent' not found") => true
}
assert(failedOnMissingConfig, "Expected missing configuration to fail")
println("COURSIER_LICENSE_REPORT_TEST_OK")
""".strip()

    result = run_sbt(f"eval {{ {scala_check} }}")
    output = result.stdout + result.stderr
    assert result.returncode == 0 and "COURSIER_LICENSE_REPORT_TEST_OK" in output, (
        f"CoursierLicenseReport unit check failed (exit {result.returncode}):\n{output}"
    )


def verify_server_license_check_end_to_end() -> None:
    """Confirm server/licenseCheck fails when GPL/LGPL exclusions are cleared."""
    result = run_sbt(
        "set server / licenseDepExclusions := PartialFunction.empty",
        "server / licenseCheck",
    )
    output = result.stdout + result.stderr
    assert result.returncode != 0, f"Expected server/licenseCheck to fail without exclusions:\n{output}"
    assert "Found non-allowed licenses" in output, f"Missing expected failure message:\n{output}"


def main() -> None:
    verify_pick_license_and_build_report()
    verify_server_license_check_end_to_end()
    print("CoursierLicenseReport tests passed")


if __name__ == "__main__":
    main()
