package io.unitycatalog.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** bin/uc runs the CLI with the classpath the build wrote. */
public class CliLauncherTest {

  @Test
  void runsTheCliFromAFolderWhosePathHasASpace(@TempDir Path tempDir) throws Exception {
    Path dir = tempDir.resolve("my checkout");
    Path javaArgs = tempDir.resolve("java-args");
    String classpath = createSourceCheckout(dir, javaArgs);
    Files.createFile(dir.resolve("examples/cli/target/unitycatalog-cli-0.0.0.jar"));

    runCli(dir);

    assertThat(Files.readAllLines(javaArgs))
        .containsExactly(
            "-cp", classpath, "io.unitycatalog.cli.UnityCatalogCli", "catalog", "list");
  }

  @Test
  void buildsTheCliFromAFolderWhosePathHasASpace(@TempDir Path tempDir) throws Exception {
    Path dir = tempDir.resolve("my checkout");
    Path calls = tempDir.resolve("sbt-calls");
    // Without the CLI jar, the launcher runs the build first.
    createSourceCheckout(dir, tempDir.resolve("java-args"));
    writeExecutable(dir.resolve("build/sbt"), "echo \"$@\" >> '" + calls + "'\n");

    runCli(dir);

    assertThat(calls).exists();
    assertThat(Files.readAllLines(calls)).containsExactly("-info clean package");
  }

  /**
   * Lays out a source checkout in {@code dir}, without the CLI jar, whose java only records its
   * arguments in {@code javaArgs}. Returns the classpath that its build wrote.
   */
  private static String createSourceCheckout(Path dir, Path javaArgs) throws IOException {
    Path root = Path.of("").toAbsolutePath();
    while (root != null && !Files.isRegularFile(root.resolve("bin/uc"))) {
      root = root.getParent();
    }
    assertThat(root).isNotNull();
    Files.createDirectories(dir.resolve("bin"));
    Files.copy(root.resolve("bin/uc"), dir.resolve("bin/uc"));
    Files.createDirectories(dir.resolve("examples/cli/src/main/java/io/unitycatalog/cli"));
    Files.createFile(
        dir.resolve("examples/cli/src/main/java/io/unitycatalog/cli/UnityCatalogCli.java"));
    Files.createDirectories(dir.resolve("examples/cli/target"));
    String classpath =
        dir.resolve("examples/cli/target/classes") + ":" + dir.resolve("lib/a b.jar");
    Files.writeString(dir.resolve("examples/cli/target/classpath"), classpath);
    writeExecutable(dir.resolve("fake/java"), "printf '%s\\n' \"$@\" > '" + javaArgs + "'\n");
    return classpath;
  }

  private static void runCli(Path dir) throws Exception {
    ProcessBuilder launcher =
        new ProcessBuilder(dir.resolve("bin/uc").toString(), "catalog", "list");
    launcher.environment().put("PATH", dir.resolve("fake") + ":" + System.getenv("PATH"));
    launcher.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
    assertThat(launcher.start().waitFor()).isZero();
  }

  private static void writeExecutable(Path file, String body) throws IOException {
    Files.createDirectories(file.getParent());
    Files.writeString(file, "#!/bin/sh\n" + body);
    Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rwxr-xr-x"));
  }
}
