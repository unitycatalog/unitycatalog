package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Regression tests for {@code dev/check-migration-steps.sh}, covering SQL and Java steps, and
 * OpenSharing's steps, which are numbered on their own.
 */
class CheckMigrationStepsScriptTest {

  private static final Path SCRIPT = Path.of("dev/check-migration-steps.sh").toAbsolutePath();

  private static final String SQL_STEP = "server/src/main/resources/db/migration/h2/";
  private static final String EFFECTS = "server/src/main/resources/schema-effects/h2/";
  private static final String JAVA_DIR = "server/src/main/java/io/unitycatalog/server/migrate/";
  private static final String OS_SQL_STEP =
      "server/src/main/resources/db/migration-opensharing/h2/";
  private static final String OS_EFFECTS =
      "server/src/main/resources/schema-effects-opensharing/h2/";

  @TempDir Path repo;

  @Test
  void refusesEditingMergedJavaStep() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V18__drop_old_check.java", "// edited\n");
    commit("edit java step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("V18__drop_old_check.java");
  }

  @Test
  void refusesDeletingMergedJavaStep() throws Exception {
    initBaseRepo();
    Files.delete(repo.resolve(JAVA_DIR + "V18__drop_old_check.java"));
    commit("delete java step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("V18__drop_old_check.java");
  }

  @ParameterizedTest
  @ValueSource(strings = {"DropRangeCheckMigration.java", "UniqueKeyMigration.java"})
  void refusesEditingSharedJavaHelper(String helper) throws Exception {
    initBaseRepo();
    write(JAVA_DIR + helper, "// edited helper\n");
    commit("edit helper");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains(helper);
  }

  @Test
  void refusesEditingAHelperThatAReleasedStepUses() throws Exception {
    initBaseRepo();
    git("tag", "v1.0.0");
    write(JAVA_DIR + "DropRangeCheckMigration.java", "// edited helper\n");
    commit("edit helper");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("DropRangeCheckMigration.java");
  }

  @Test
  void acceptsEditingAHelperThatNoReleasedStepUses() throws Exception {
    // V18 of release v1.0.0 extends DropRangeCheckMigration only, so UniqueKeyMigration is
    // unreleased.
    initBaseRepo();
    git("tag", "v1.0.0");
    write(JAVA_DIR + "UniqueKeyMigration.java", "public class UniqueKeyMigration {}\n");
    commit("edit helper");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).as(r.output()).isEqualTo(0);
  }

  @ParameterizedTest
  @ValueSource(strings = {"db/unique-keys/V17", "db/unique-keys-opensharing/V2"})
  void refusesEditingAMergedUniqueKeyDeclaration(String declaration) throws Exception {
    initBaseRepo();
    write("server/src/main/resources/" + declaration + ".properties", "t(a).fix=b\n");
    commit("edit unique key declaration");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains(declaration + ".properties");
  }

  @Test
  void refusesJavaStepNumberedBelowExistingSqlStep() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V19__out_of_order.java", "class V19__out_of_order {}\n");
    write(EFFECTS + "V19.txt", "- check uc_functions x\n");
    commit("add out-of-order java step below V20 SQL");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("not above step 20");
  }

  @Test
  void refusesSqlStepNumberedBelowExistingJavaStep() throws Exception {
    initBaseRepoWithJavaHighest();
    write(SQL_STEP + "V19__out_of_order.sql", "SELECT 1;\n");
    write(EFFECTS + "V19.txt", "+ check uc_functions y\n");
    commit("add out-of-order sql step below V21 Java");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("not above step 21");
  }

  @Test
  void refusesNewJavaStepOnReleaseBranch() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V21__new_java.java", "class V21__new_java {}\n");
    write(EFFECTS + "V21.txt", "- check uc_functions z\n");
    commit("add java step on release branch");

    Result r = runScript("base", "branch-0.8");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("Release branches take no new steps");
  }

  @Test
  void acceptsNewJavaStepAboveAllExistingSteps() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V21__new_java.java", "class V21__new_java {}\n");
    write(EFFECTS + "V21.txt", "- check uc_functions z\n");
    commit("add valid java step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isZero();
  }

  /** OpenSharing's steps are numbered on their own, below Unity Catalog's. */
  @Test
  void acceptsAnOpenSharingStepAboveItsTracksSteps() throws Exception {
    initBaseRepo();
    write(OS_SQL_STEP + "V3__add_index.sql", "SELECT 1;\n");
    write(OS_EFFECTS + "V3.txt", "+ index os_shares.idx_x unique=false column=x#1\n");
    commit("add OpenSharing step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  @Test
  void refusesAnOpenSharingStepNotAboveItsTracksSteps() throws Exception {
    initBaseRepo();
    write(OS_SQL_STEP + "V2__out_of_order.sql", "SELECT 1;\n");
    commit("add out-of-order OpenSharing step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("not above step 2, the highest of its track");
  }

  /** An OpenSharing Java step is named V<n>__opensharing_*.java and is numbered on its own. */
  @Test
  void acceptsAnOpenSharingJavaStepAboveItsTracksStepsButBelowUnityCatalogs() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V3__opensharing_x.java", "class V3__opensharing_x {}\n");
    write(OS_EFFECTS + "V3.txt", "+ table os_x\n");
    commit("add OpenSharing Java step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).as(r.output()).isZero();
  }

  @Test
  void refusesAnOpenSharingJavaStepNotAboveItsTracksSteps() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V2__opensharing_x.java", "class V2__opensharing_x {}\n");
    commit("add out-of-order OpenSharing Java step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("not above step 2, the highest of its track");
  }

  @Test
  void refusesAUnityCatalogJavaStepBelowItsTracksSteps() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V5__uc_x.java", "class V5__uc_x {}\n");
    commit("add out-of-order Unity Catalog Java step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("not above step 20, the highest of its track");
  }

  @Test
  void refusesEditingAMergedOpenSharingStep() throws Exception {
    initBaseRepo();
    write(OS_SQL_STEP + "V1__create_shares.sql", "SELECT 2;\n");
    commit("edit OpenSharing step");

    Result r = runScript("base", "main");
    assertThat(r.exitCode()).isEqualTo(1);
    assertThat(r.output()).contains("V1__create_shares.sql");
  }

  private void initBaseRepo() throws Exception {
    git("init", "-b", "main");
    git("config", "user.email", "test@example.com");
    git("config", "user.name", "Test");
    git("config", "commit.gpgSign", "false");
    write(SQL_STEP + "V17__add_check.sql", "SELECT 1;\n");
    write(EFFECTS + "V17.txt", "+ check uc_functions a\n");
    write(JAVA_DIR + "DropRangeCheckMigration.java", "class DropRangeCheckMigration {}\n");
    write(JAVA_DIR + "UniqueKeyMigration.java", "class UniqueKeyMigration {}\n");
    write(
        JAVA_DIR + "V18__drop_old_check.java",
        "class V18__drop_old_check extends DropRangeCheckMigration {}\n");
    write(EFFECTS + "V18.txt", "- check uc_functions a\n");
    write(SQL_STEP + "V20__later_sql.sql", "SELECT 1;\n");
    write(EFFECTS + "V20.txt", "+ check uc_functions b\n");
    write(OS_SQL_STEP + "V1__create_shares.sql", "SELECT 1;\n");
    write(OS_EFFECTS + "V1.txt", "+ table os_shares\n");
    write(OS_SQL_STEP + "V2__create_recipients.sql", "SELECT 1;\n");
    write(OS_EFFECTS + "V2.txt", "+ table os_recipients\n");
    write("server/src/main/resources/db/unique-keys/V17.properties", "t(a).fix=a\n");
    write("server/src/main/resources/db/unique-keys-opensharing/V2.properties", "t(a).fix=a\n");
    commit("base");
    git("branch", "base");
  }

  private void initBaseRepoWithJavaHighest() throws Exception {
    initBaseRepo();
    write(JAVA_DIR + "V21__top_java.java", "class V21__top_java {}\n");
    write(EFFECTS + "V21.txt", "- check uc_functions b\n");
    commit("bump base with V21 java");
    git("branch", "-f", "base");
  }

  private void write(String relativePath, String content) throws IOException {
    Path file = repo.resolve(relativePath);
    Files.createDirectories(file.getParent());
    Files.writeString(file, content, StandardCharsets.UTF_8);
  }

  private void commit(String message) throws Exception {
    git("add", "-A");
    git("commit", "--no-verify", "-m", message);
  }

  private void git(String... args) throws Exception {
    List<String> cmd = new ArrayList<>();
    cmd.add("git");
    cmd.addAll(List.of(args));
    Result r = exec(cmd);
    assertThat(r.exitCode()).as(String.join(" ", cmd) + "\n" + r.output()).isZero();
  }

  private Result runScript(String baseRef, String baseBranch) throws Exception {
    return exec(List.of("bash", SCRIPT.toString(), baseRef, baseBranch));
  }

  private Result exec(List<String> command) throws Exception {
    Process process =
        new ProcessBuilder(command).directory(repo.toFile()).redirectErrorStream(true).start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    int exit = process.waitFor();
    return new Result(exit, output);
  }

  private record Result(int exitCode, String output) {}
}
