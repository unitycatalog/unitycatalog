// Prints a 24-hour access token for an email, signed with the key of the server in the current
// directory. Run it from the server's home after the server's first start, with absolute paths:
//
//   java -cp "$(cat "$REPO/server/target/classpath")" \
//     "$REPO/examples/knowledge-demo/setup/DevToken.java" <email>
//
// The demo's analyst token comes from here. Whoever can run it can mint a token for any user, so it
// is for the local demo only.

import io.unitycatalog.server.security.SecurityConfiguration;
import io.unitycatalog.server.security.SecurityContext;
import io.unitycatalog.server.utils.ServerProperties;
import java.nio.file.Path;
import java.time.Duration;

public final class DevToken {
  private DevToken() {}

  public static void main(String[] args) {
    if (args.length != 1) {
      System.err.println("usage: DevToken <email>");
      System.exit(2);
    }
    Path conf = Path.of("etc/conf");
    ServerProperties properties = new ServerProperties("etc/conf/server.properties");
    SecurityContext context =
        new SecurityContext(
            conf,
            SecurityConfiguration.load(properties, conf),
            "server",
            SecurityContext.Issuers.INTERNAL);
    System.out.println(context.createAccessToken(args[0], Duration.ofHours(24)));
  }
}
