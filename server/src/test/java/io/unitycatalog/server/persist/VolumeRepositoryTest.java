package io.unitycatalog.server.persist;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpRequest;
import com.linecorp.armeria.common.util.SafeCloseable;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.CreateCatalog;
import io.unitycatalog.server.model.CreateSchema;
import io.unitycatalog.server.model.CreateVolumeRequestContent;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class VolumeRepositoryTest {
  @TempDatabase private TestDatabase testDatabase;
  @TempDir private Path tempDir;

  private Repositories repositories;
  private SafeCloseable requestContext;

  @BeforeEach
  void setUp() {
    requestContext = ServiceRequestContext.of(HttpRequest.of(HttpMethod.POST, "/")).push();
    repositories =
        new Repositories(testDatabase.sessionFactory(), new ServerProperties(new Properties()));
    repositories.getMetastoreRepository().initMetastoreIfNeeded();
    repositories.getCatalogRepository().addCatalog(new CreateCatalog().name("c"));
    repositories.getSchemaRepository().createSchema(new CreateSchema().catalogName("c").name("s"));
  }

  @AfterEach
  void tearDown() {
    requestContext.close();
  }

  /** A create without a volume_type is an INVALID_ARGUMENT, and creates no volume. */
  @Test
  void createVolumeRequiresVolumeType() {
    VolumeRepository volumes = repositories.getVolumeRepository();
    CreateVolumeRequestContent request =
        new CreateVolumeRequestContent()
            .catalogName("c")
            .schemaName("s")
            .name("v")
            .storageLocation(tempDir.resolve("v").toUri().toString());
    assertThatThrownBy(() -> volumes.createVolume(request))
        .isInstanceOf(BaseException.class)
        .hasMessage("volume_type is required.")
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.INVALID_ARGUMENT);
    assertThatThrownBy(() -> volumes.getVolume("c.s.v"))
        .isInstanceOf(BaseException.class)
        .extracting(e -> ((BaseException) e).getErrorCode())
        .isEqualTo(ErrorCode.NOT_FOUND);
  }
}
