package io.unitycatalog.server.migrate;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class RunLockTest {

  @Test
  void mysqlLockNameIsStableAcrossReleases() throws Exception {
    assertThat(SchemaMigrator.RunLock.mysqlLockName("ucdb"))
        .isEqualTo("uc_migrate.68a648de53b8bb2b98f8766654139c30d1bbb906");
  }
}
