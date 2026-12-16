package io.unitycatalog.server.service.knowledge;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.StringWriter;
import java.util.List;
import java.util.Map;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.WriterAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;

/** Missing catalog targets are omitted without leaking their records or failing the export. */
public class KnowledgeTurtleMissingAssetTest {
  @Test
  public void missing_page_link_target_is_omitted() {
    for (String type : List.of("ASSET_TYPE_UC_TABLE")) {
      String line =
          "{\"asset_link\":{\"name\":\"pages/p/asset-link-categories/DATA_MAPPING/asset-links/x\","
              + "\"asset_type\":\""
              + type
              + "\",\"asset_scope_id\":\"scope\",\"asset_id\":\"kp.s.missing\"}}";
      String output = new KnowledgeTurtle("urn:test:", Map.of()).render(List.of(line), null);
      assertThat(output)
          .doesNotContain("kp.s.missing", "uc:assetLink", "rdfs:seeAlso")
          .endsWith("[] a uc:ExportPage .\n");
    }
  }

  @Test
  public void skipped_assets_log_only_the_type_and_record_name() {
    StringWriter warnings = new StringWriter();
    WriterAppender appender =
        WriterAppender.newBuilder()
            .setName("missingAssetWarnings")
            .setLayout(PatternLayout.newBuilder().setPattern("%level %msg%n").build())
            .setTarget(warnings)
            .build();
    Logger logger = (Logger) LogManager.getLogger(KnowledgeTurtle.class);
    Level previous = logger.getLevel();
    appender.start();
    try {
      Configurator.setLevel(logger.getName(), Level.WARN);
      logger.addAppender(appender);
      String link =
          "{\"asset_link\":{\"name\":\"pages/p/asset-link-categories/DATA_MAPPING/asset-links/x\","
              + "\"asset_type\":\"ASSET_TYPE_UC_TABLE\","
              + "\"asset_id\":\"hidden.catalog.table\"}}";
      String property =
          "{\"page\":{\"name\":\"pages/property\",\"page_type\":\"PROPERTY\","
              + "\"data_mapping\":{\"asset_type\":\"ASSET_TYPE_UC_TABLE\","
              + "\"asset_id\":\"hidden.catalog.mapping\"}}}";
      new KnowledgeTurtle("urn:test:", Map.of()).render(List.of(link, property), null);
      assertThat(warnings.toString())
          .contains(
              "WARN",
              "pages/p/asset-link-categories/DATA_MAPPING/asset-links/x",
              "ASSET_TYPE_UC_TABLE",
              "pages/property",
              "ASSET_TYPE_UC_TABLE")
          .doesNotContain("hidden.catalog.table", "hidden.catalog.table", "hidden.catalog.mapping");
      assertThat(warnings.toString().lines().toList()).hasSize(2);
    } finally {
      logger.removeAppender(appender);
      Configurator.setLevel(logger.getName(), previous);
      appender.stop();
    }
  }
}
