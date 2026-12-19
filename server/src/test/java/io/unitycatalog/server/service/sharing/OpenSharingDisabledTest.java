package io.unitycatalog.server.service.sharing;

import static org.assertj.core.api.Assertions.assertThat;

import com.linecorp.armeria.client.WebClient;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import com.linecorp.armeria.common.HttpHeaderNames;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.RequestHeaders;
import io.unitycatalog.server.base.auth.BaseAuthCRUDTest;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.Test;

/**
 * With server.opensharing.enabled left at false, UC serves none of OpenSharing's routes and has
 * none of its tables.
 */
public class OpenSharingDisabledTest extends BaseAuthCRUDTest {

  @Test
  public void servesNoSharingRoutes() {
    assertThat(get("/api/1.0/opensharing/shares").status().code()).isEqualTo(404);
    // UC answers any path under its API prefix that no service serves the same way.
    AggregatedHttpResponse unrouted = get("/api/2.1/unity-catalog/no-such-service");
    assertThat(unrouted.status().isSuccess()).isFalse();
    for (String route : List.of("shares", "recipients")) {
      assertThat(get("/api/2.1/unity-catalog/opensharing/provider/" + route).status())
          .as(route)
          .isEqualTo(unrouted.status());
    }
  }

  /** The server serves, authorization included, on a database without them. */
  @Test
  public void servesWithoutOpenSharingsTables() throws SQLException {
    assertThat(openSharingTables()).isEmpty();

    assertThat(get("/api/2.1/unity-catalog/catalogs").status().code()).isEqualTo(200);
    assertThat(get("/api/2.1/unity-catalog/permissions/metastore/metastore").status().code())
        .isEqualTo(200);
  }

  private List<String> openSharingTables() throws SQLException {
    List<String> tables = new ArrayList<>();
    try (Connection connection = hibernateConfigurator.getDataSource().getConnection()) {
      DatabaseMetaData metaData = connection.getMetaData();
      try (ResultSet rs =
          metaData.getTables(connection.getCatalog(), connection.getSchema(), null, null)) {
        while (rs.next()) {
          String name = rs.getString("TABLE_NAME").toLowerCase(Locale.ROOT);
          if (name.startsWith("os_")) {
            tables.add(name);
          }
        }
      }
    }
    return tables;
  }

  private AggregatedHttpResponse get(String path) {
    RequestHeaders headers =
        RequestHeaders.builder(HttpMethod.GET, path)
            .add(HttpHeaderNames.AUTHORIZATION, "Bearer " + securityContext.createServiceToken())
            .build();
    return WebClient.of(serverConfig.getServerUrl()).execute(headers).aggregate().join();
  }
}
