package io.unitycatalog.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLOutputFactory;
import org.junit.jupiter.api.Test;

/**
 * hadoop-client-runtime registers a relocated Woodstox that Jackson XML (S3Mock, the Azure SDK)
 * can't use, so StAX must resolve to Woodstox's own factories.
 */
public class StaxProviderTest {

  private static final List<String> PROPERTIES =
      List.of(
          "javax.xml.stream.XMLInputFactory",
          "javax.xml.stream.XMLOutputFactory",
          "javax.xml.stream.XMLEventFactory");

  private static final String WOODSTOX =
      "com.ctc.wstx.stax.WstxInputFactory"
          + " com.ctc.wstx.stax.WstxOutputFactory"
          + " com.ctc.wstx.stax.WstxEventFactory";

  @Test
  public void staxResolvesToWoodstox() {
    assertThat(factories()).isEqualTo(WOODSTOX);
  }

  /**
   * The test JVM sets the properties itself, so this runs a JVM without them, where only the
   * server's static block can.
   */
  @Test
  public void loadingTheServerPicksWoodstox() throws Exception {
    Path java = Path.of(System.getProperty("java.home"), "bin", "java");
    Process child =
        new ProcessBuilder(
                java.toString(),
                "-cp",
                System.getProperty("java.class.path"),
                LoadServer.class.getName())
            .directory(new File(System.getProperty("user.dir")))
            .redirectErrorStream(true)
            .start();
    assertThat(child.waitFor(2, TimeUnit.MINUTES)).isTrue();
    String output = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(child.exitValue()).as(output).isZero();
    assertThat(output.lines().reduce((first, second) -> second).orElse(""))
        .as(output)
        .isEqualTo(WOODSTOX);
  }

  @Test
  public void serverSetsWoodstoxUnlessTheOperatorChoseAnother() {
    List<String> saved = PROPERTIES.stream().map(System::getProperty).toList();
    try {
      PROPERTIES.forEach(System::clearProperty);
      System.setProperty(PROPERTIES.get(0), "custom.InputFactory");
      UnityCatalogServer.useWoodstoxForStax();
      assertThat(System.getProperty(PROPERTIES.get(0))).isEqualTo("custom.InputFactory");
      assertThat(System.getProperty(PROPERTIES.get(1)))
          .isEqualTo("com.ctc.wstx.stax.WstxOutputFactory");
      assertThat(System.getProperty(PROPERTIES.get(2)))
          .isEqualTo("com.ctc.wstx.stax.WstxEventFactory");
    } finally {
      for (int i = 0; i < PROPERTIES.size(); i++) {
        if (saved.get(i) == null) {
          System.clearProperty(PROPERTIES.get(i));
        } else {
          System.setProperty(PROPERTIES.get(i), saved.get(i));
        }
      }
    }
  }

  private static String factories() {
    return XMLInputFactory.newInstance().getClass().getName()
        + " "
        + XMLOutputFactory.newInstance().getClass().getName()
        + " "
        + XMLEventFactory.newInstance().getClass().getName();
  }

  /** Loads the server class, which runs its static block, and prints the factories StAX picks. */
  public static final class LoadServer {
    public static void main(String[] args) throws ClassNotFoundException {
      Class.forName(UnityCatalogServer.class.getName());
      System.out.println(factories());
    }
  }
}
