import sbt._
import sbt.Keys._

import scala.util.Try

/**
 * Opt-in parallel test execution: splits each project's test suites across several forked JVMs.
 *
 * By default sbt forks one JVM per project and runs its suites serially, one project at a time.
 * When TEST_PARALLELISM is set, each project's suites are split into groups, each run in its own
 * forked JVM, and at most TEST_PARALLELISM test JVMs run at once across all projects.
 * TEST_JVM_HEAP, if set, is the max heap of each test JVM (e.g. `4g`).
 *
 * `settings` goes on every project; `globalSettings` goes once on the build.
 *
 * Suites are assigned longest first to the least loaded group. Durations come from
 * TEST_DURATIONS_FILE (CSV of `suite,seconds`, as written by dev/run-tests.py; a per-database
 * configuration's suites are `[<config>] <suite>`); a suite missing from it counts as
 * `unlistedSuiteSeconds`, a short suite's time, so a file only needs the slow suites (CI's
 * project/test-durations.csv lists only those). A project gets no more groups than needed to
 * finish in the time of its longest suite, which leaves JVM slots to other projects. Each group
 * gets its own java.io.tmpdir under the project's target directory.
 *
 * TEST_SHARD=i/n (1 <= i <= n) keeps only the i-th of n shards of each project's suites, split the
 * same way, so that n CI jobs together run every suite once (`shardSettings`, on every project
 * with commonSettings). Every job must see the same suites and TEST_DURATIONS_FILE: durations
 * decide which shard runs a suite, not whether it runs.
 */
object TestParallelization {

  private lazy val parallelism: Option[Int] = sys.env.get("TEST_PARALLELISM").map { value =>
    Try(value.trim.toInt).toOption.filter(_ >= 1).getOrElse(
      sys.error(s"TEST_PARALLELISM must be a positive integer, got '$value'"))
  }

  private lazy val jvmHeapOptions: Seq[String] =
    sys.env.get("TEST_JVM_HEAP").map(_.trim).filter(_.nonEmpty).map(heap => s"-Xmx$heap").toSeq

  private lazy val suiteDurations: Map[String, Double] =
    sys.env.get("TEST_DURATIONS_FILE").map(file).filter(_.isFile).toSeq
      .flatMap(f => IO.readLines(f))
      .flatMap { line =>
        line.split(',') match {
          case Array(suite, seconds) => Try(suite.trim -> seconds.trim.toDouble).toOption
          case _ => None
        }
      }
      .toMap

  lazy val settings: Seq[Setting[_]] = settingsFor(Test)

  /**
   * The same grouping for the test configuration `config` (Test, or a per-database configuration
   * that extends it). Each configuration gets its own tmpdir root, since configurations run at the
   * same time and each clears its root first.
   */
  def settingsFor(config: Configuration): Seq[Setting[_]] = parallelism.toSeq.flatMap { maxJvms =>
    Seq(
      config / testGrouping := {
        val tests = (config / definedTests).value
        val forkOpts = (config / forkOptions).value
        val tmpRoot = target.value / "test-tmp" / config.name
        IO.delete(tmpRoot)
        // Test keeps its log text; a per-database configuration adds its name.
        val label = if (config == Test) name.value else s"${name.value} / ${config.name}"
        val groups = balance(tests, maxJvms, durationKey(config))
        val estimate = groups.map(_._2).foldLeft(0.0)(math.max)
        streams.value.log.info(
          f"$label: ${tests.size} suites in ${groups.size} test JVMs, " +
            f"longest group ~$estimate%.0fs")
        groups.zipWithIndex.map { case ((groupTests, load), i) =>
          streams.value.log.info(
            f"$label test-group-$i: ${groupTests.size} suites, ~$load%.0fs")
          val tmpDir = tmpRoot / i.toString
          IO.createDirectory(tmpDir)
          val opts = forkOpts.withRunJVMOptions(
            forkOpts.runJVMOptions ++ jvmHeapOptions :+
              s"-Djava.io.tmpdir=${tmpDir.getAbsolutePath}")
          Tests.Group(s"${config.name}-group-$i", groupTests, Tests.SubProcess(opts))
        }
      }
    )
  }

  lazy val globalSettings: Seq[Setting[_]] = parallelism.toSeq.map { maxJvms =>
    // Replaces sbt's default rules, which allow a single forked test group at a time. This drops
    // the rules plugins add too, so restate them.
    Global / concurrentRestrictions := Seq(
      Tags.limitAll(java.lang.Runtime.getRuntime.availableProcessors),
      Tags.limit(Tags.ForkedTestGroup, maxJvms),
      Tags.exclusiveGroup(Tags.Clean),
      // sbt-assembly's own rule.
      Tags.limit(sbtassembly.Assembly.assemblyTag, 1))
  }

  // About the mean of the suites that take under a minute on MySQL.
  private val unlistedSuiteSeconds = 7.0

  /** The name under which dev/run-tests.py records `config`'s duration of a suite. */
  private def durationKey(config: Configuration)(test: TestDefinition): String =
    if (config == Test) test.name else s"[${config.name}] ${test.name}"

  /**
   * Splits tests into groups of roughly equal total duration. Uses at most `maxGroups` groups, and
   * no more than `total / longest`: more groups could not finish before the longest suite does.
   * Returns each group with its estimated duration in seconds.
   */
  private def balance(
      tests: Seq[TestDefinition],
      maxGroups: Int,
      key: TestDefinition => String): Seq[(Seq[TestDefinition], Double)] = {
    if (tests.isEmpty) return Seq.empty
    def duration(t: TestDefinition) = suiteDurations.getOrElse(key(t), unlistedSuiteSeconds)

    val sorted = tests.sortBy(t => (-duration(t), t.name))
    val total = sorted.map(duration).sum
    val longest = duration(sorted.head)
    val numGroups = Seq(maxGroups, tests.size, math.ceil(total / longest).toInt).min.max(1)
    val loads = Array.fill(numGroups)(0.0)
    val groups = Array.fill(numGroups)(Vector.empty[TestDefinition])
    sorted.foreach { t =>
      val i = loads.indices.minBy(loads)
      loads(i) += duration(t)
      groups(i) :+= t
    }
    groups.toSeq.zip(loads)
  }

  /** The 0-based index and count of TEST_SHARD. */
  private lazy val shard: Option[(Int, Int)] = sys.env.get("TEST_SHARD").map { value =>
    value.trim.split('/').map(part => Try(part.toInt).toOption) match {
      case Array(Some(i), Some(n)) if 1 <= i && i <= n => (i - 1, n)
      case _ => sys.error(s"TEST_SHARD must be i/n with 1 <= i <= n, got '$value'")
    }
  }

  /**
   * With TEST_SHARD, a project defines only its shard's suites, so `test`, the grouping above and
   * the configurations that take Test's suites run only those. Lists them for
   * project/scripts/check_test_shards.py in target/test-shard/: `<project>.all` holds every suite,
   * `<project>.mine` this shard's.
   */
  lazy val shardSettings: Seq[Setting[_]] = shard.toSeq.map { case (index, count) =>
    Test / definedTests := {
      val all = (Test / definedTests).value
      val mine = balance(all, count, durationKey(Test)).lift(index).map(_._1).getOrElse(Seq.empty)
      val dir = (ThisBuild / baseDirectory).value / "target" / "test-shard"
      IO.writeLines(dir / s"${name.value}.all", all.map(_.name).distinct.sorted)
      IO.writeLines(dir / s"${name.value}.mine", mine.map(_.name).distinct.sorted)
      mine
    }
  }
}
