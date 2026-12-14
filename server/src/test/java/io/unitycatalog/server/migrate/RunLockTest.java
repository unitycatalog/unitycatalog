package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class RunLockTest {

  @Test
  void mysqlLockNameIsStableAcrossReleases() throws Exception {
    assertThat(SchemaMigrator.RunLock.mysqlLockName("ucdb".getBytes(StandardCharsets.UTF_8)))
        .isEqualTo("uc_migrate.a2ce47163ab4bd528170d43b7377bfe7faf76571");
  }
}
