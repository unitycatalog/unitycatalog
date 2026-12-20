package io.unitycatalog.server.utils;

import com.google.common.annotations.VisibleForTesting;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.OptionGroup;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;

@Setter
@Getter
public class OptionParser {
  private int port = 8080;
  private Integer observabilityPort;
  private boolean checkSchema;
  private boolean upgradeSchema;
  private boolean fixDuplicates;

  private final Options options = new Options();

  public OptionParser() {
    options.addOption(
        Option.builder("p")
            .longOpt("port")
            .hasArg()
            .desc("Port number to run the server on. Default is 8080.")
            .type(Integer.class)
            .build());
    options.addOption(
        Option.builder()
            .longOpt("obs-port")
            .hasArg()
            .desc("Enable health and metrics on this port (1-65535). Disabled when omitted.")
            .type(Integer.class)
            .build());
    // One schema command at a time.
    OptionGroup schemaCommands = new OptionGroup();
    schemaCommands.addOption(
        Option.builder()
            .longOpt("check-schema")
            .desc(
                "Check whether this release can upgrade the database's schema, without changing"
                    + " it, then exit: 0 if it can, 1 if not. Can run while servers of the previous"
                    + " release still run (not on H2).")
            .build());
    schemaCommands.addOption(
        Option.builder()
            .longOpt("upgrade-schema")
            .desc(
                "Upgrade the database's schema to this release, or set up an empty database, then"
                    + " exit: 0 on success, 1 if not. Stop every server of the previous release"
                    + " first; after a failure, fix the cause it names (or restore the backup, see"
                    + " docs/server/upgrades.md) and run it again.")
            .build());
    schemaCommands.addOption(
        Option.builder()
            .longOpt("fix-duplicates")
            .desc(
                "Walk through the rows that break a unique key that --upgrade-schema adds, and"
                    + " rename the ones you pick, then exit: 0 when none is left, 1 if not. Stop"
                    + " every server first; it reads the answers from standard input.")
            .build());
    options.addOptionGroup(schemaCommands);
    options.addOption(
        Option.builder("v")
            .longOpt("version")
            .hasArg(false)
            .desc("Display the version of the Unity Catalog server")
            .build());
    options.addOption("h", "help", false, "Print help message.");
  }

  private void printHelpAndExit(int code) {
    new HelpFormatter().printHelp("bin/start-uc-server", options);
    exit(code);
  }

  @VisibleForTesting
  protected void exit(int code) {
    System.exit(code);
  }

  /**
   * Parse the command line arguments
   *
   * @param args the command line arguments
   */
  public void parse(String[] args) {
    CommandLineParser parser = new DefaultParser();
    try {
      CommandLine cmd = parser.parse(options, args);
      if (cmd.hasOption("h")) {
        printHelpAndExit(0);
      }
      if (cmd.hasOption("v")) {
        System.out.println(VersionUtils.VERSION);
        exit(0);
      }
      if (cmd.hasOption("p")) {
        setPort(cmd.getParsedOptionValue("p"));
      }
      if (cmd.hasOption("obs-port")) {
        setObservabilityPort(cmd.getParsedOptionValue("obs-port"));
      }
      setCheckSchema(cmd.hasOption("check-schema"));
      setUpgradeSchema(cmd.hasOption("upgrade-schema"));
      setFixDuplicates(cmd.hasOption("fix-duplicates"));
    } catch (ParseException e) {
      System.out.println();
      System.out.println("Parsing Failed. Reason: " + e.getMessage());
      System.out.println();
      printHelpAndExit(-1);
    }
  }
}
