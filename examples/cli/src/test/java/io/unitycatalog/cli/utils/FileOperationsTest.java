package io.unitycatalog.cli.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class FileOperationsTest {

  /**
   * The local-location cases of the server's {@code NormalizedURLTest}, with whether the server
   * accepts each one. The CLI must reject the same ones before Delta Kernel writes anything.
   */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      textBlock =
          """
          file:/tmp/mydir/                     | true
          file:/tmp/mydir//////                | true
          file:/tmp                            | true
          file://tmp                           | true
          file:///tmp                          | true
          file:////tmp                         | true
          file:/                               | true
          file://///                           | true
          /tmp/mydir/                          | true
          /tmp/mydir//////                     | true
          //tmp                                | true
          /                                    | true
          /////                                | true
          file:///data/%74                     | true
          file:///data/my%20table              | true
          file:///data/a%25b                   | true
          file:///data/a%2e%2eb                | true
          file:///data/a%2E%2Eb                | true
          file:///data/%252e%252e/x            | true
          /data/a%2Fb                          | true
          file:///data/a/../b                  | true
          /data/a/../b                         | true
          file://data/../etc/x                 | true
          file:///data/a%2Fb                   | false
          file:///data/a%2fb                   | false
          file:///data/a%2F                    | false
          file:///data/root/%2e%2e/etc         | false
          file:///data/root/%2E%2E/etc         | false
          file:///data/root/%2e%2E/etc         | false
          file:///data/root/.%2e/etc           | false
          file:///data/root/%2E./etc           | false
          file:///data/root/%2e/etc            | false
          file:///data/root/%2e%2e             | false
          file:///../etc                       | false
          file:///data/../../etc               | false
          /../etc                              | false
          file:///data/a%00b                   | false
          file://data%2Froot%2F..%2F..%2Fetc/x | false
          file://%2e%2e/etc                    | false
          file://[::1]/x                       | false
          file:///data/t?x=1                   | false
          file:///data/t#frag                  | false
          file:a/b                             | false
          """)
  public void testLocalLocationsMatchTheServer(String location, boolean isAccepted) {
    if (isAccepted) {
      assertThat(FileOperations.toStandardizedURIString(location)).startsWith("file:");
    } else {
      assertThatThrownBy(() -> FileOperations.toStandardizedURIString(location))
          .isInstanceOf(CliException.class)
          .hasMessageContaining(location);
    }
  }
}
