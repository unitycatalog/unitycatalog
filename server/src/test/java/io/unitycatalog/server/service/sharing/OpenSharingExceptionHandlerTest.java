package io.unitycatalog.server.service.sharing;

import static io.unitycatalog.server.exception.BaseExceptionHandler.INTERNAL_ERROR_MESSAGE;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linecorp.armeria.common.AggregatedHttpResponse;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class OpenSharingExceptionHandlerTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  private final OpenSharingExceptionHandler handler = new OpenSharingExceptionHandler();

  @ParameterizedTest
  @CsvSource({
    "INVALID_ARGUMENT, 400, INVALID_PARAMETER_VALUE",
    "UNAUTHENTICATED, 401, UNAUTHENTICATED",
    "PERMISSION_DENIED, 403, PERMISSION_DENIED",
    "NOT_FOUND, 404, RESOURCE_DOES_NOT_EXIST",
    "ABORTED, 409, RESOURCE_CONFLICT",
    "RESOURCE_EXHAUSTED, 429, RESOURCE_EXHAUSTED",
    "UNIMPLEMENTED, 501, NOT_IMPLEMENTED",
  })
  public void unityCatalogFailuresKeepTheirStatusAndMessage(
      ErrorCode code, int status, String errorCode) throws IOException {
    AggregatedHttpResponse response = handle(new BaseException(code, "what went wrong"));

    assertThat(response.status().code()).isEqualTo(status);
    JsonNode body = JSON.readTree(response.contentUtf8());
    assertThat(body.path("errorCode").asText()).isEqualTo(errorCode);
    assertThat(body.path("message").asText()).isEqualTo("what went wrong");
  }

  @Test
  public void unavailableMasksItsMessageAndLogsTheOriginalException() throws IOException {
    BaseException original = new BaseException(ErrorCode.UNAVAILABLE, "connection pool exhausted");
    LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
    Configuration config = ctx.getConfiguration();
    String loggerName = OpenSharingExceptionHandler.class.getName();
    LoggerConfig loggerConfig = config.getLoggerConfig(loggerName);
    boolean createdConfig = false;
    if (!loggerConfig.getName().equals(loggerName)) {
      loggerConfig = new LoggerConfig(loggerName, Level.ERROR, true);
      config.addLogger(loggerName, loggerConfig);
      createdConfig = true;
    }
    Level previousLevel = loggerConfig.getLevel();
    CapturingAppender appender = new CapturingAppender();
    try {
      appender.start();
      loggerConfig.addAppender(appender, Level.ERROR, null);
      loggerConfig.setLevel(Level.ERROR);
      ctx.updateLoggers();

      AggregatedHttpResponse response = handle(original);

      assertThat(response.status().code()).isEqualTo(503);
      JsonNode body = JSON.readTree(response.contentUtf8());
      assertThat(body.path("errorCode").asText()).isEqualTo("UNAVAILABLE");
      assertThat(body.path("message").asText()).isEqualTo(INTERNAL_ERROR_MESSAGE);
      assertThat(response.contentUtf8()).doesNotContain("connection pool exhausted");

      List<LogEvent> events = appender.events();
      assertThat(events).hasSize(1);
      LogEvent event = events.get(0);
      assertThat(event.getLevel()).isEqualTo(Level.ERROR);
      assertThat(event.getThrown()).isSameAs(original);
    } finally {
      loggerConfig.removeAppender(appender.getName());
      loggerConfig.setLevel(previousLevel);
      if (createdConfig) {
        config.removeLogger(loggerName);
      }
      ctx.updateLoggers();
      appender.stop();
    }
  }

  @Test
  public void unityCatalogServerErrorsKeepTheirMessageFromTheCaller() throws IOException {
    AggregatedHttpResponse response =
        handle(new BaseException(ErrorCode.INTERNAL, "jdbc:h2:mem:secret failed"));

    assertThat(response.status().code()).isEqualTo(500);
    JsonNode body = JSON.readTree(response.contentUtf8());
    assertThat(body.path("errorCode").asText()).isEqualTo("INTERNAL_ERROR");
    assertThat(body.path("message").asText()).isEqualTo("internal server error");
  }

  private AggregatedHttpResponse handle(Throwable failure) {
    // OpenSharing's handler reads neither the context nor the request.
    return handler.handleException(null, null, failure).aggregate().join();
  }

  private static final class CapturingAppender extends AbstractAppender {
    private final List<LogEvent> events = new CopyOnWriteArrayList<>();

    private CapturingAppender() {
      super("OpenSharingExceptionHandlerTest", null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      events.add(event.toImmutable());
    }

    List<LogEvent> events() {
      return events;
    }
  }
}
