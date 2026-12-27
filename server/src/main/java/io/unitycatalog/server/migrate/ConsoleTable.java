package io.unitycatalog.server.migrate;

import java.util.List;

/**
 * How the schema commands print: tables and marks, in one of two styles. On a terminal the style
 * uses Unicode box characters and ANSI colors; anywhere else (a pipe, a file, Kubernetes logs) it
 * is plain ASCII with the same layout. The server has no table library, and the {@code uc} CLI's is
 * not one of its dependencies.
 */
final class ConsoleTable {

  private static final String ESC = String.valueOf((char) 27);
  private static final String RESET = ESC + "[0m";

  private final boolean terminal;

  /** {@code terminal} selects the Unicode and color style. */
  ConsoleTable(boolean terminal) {
    this.terminal = terminal;
  }

  /** The terminal style on a real terminal where {@code NO_COLOR} is unset or empty. */
  static ConsoleTable detect() {
    String noColor = System.getenv("NO_COLOR");
    return new ConsoleTable(System.console() != null && (noColor == null || noColor.isEmpty()));
  }

  /** Red cross, or {@code [x]}. */
  String error() {
    return terminal ? ESC + "[31m✖" + RESET : "[x]";
  }

  /** Green check, or {@code [ok]}. */
  String ok() {
    return terminal ? ESC + "[32m✔" + RESET : "[ok]";
  }

  String arrow() {
    return terminal ? "→" : "->";
  }

  String bullet() {
    return terminal ? "•" : "*";
  }

  String dot() {
    return terminal ? "·" : "-";
  }

  /** {@code text} dimmed on a terminal. */
  String dim(String text) {
    return terminal ? ESC + "[2m" + text + RESET : text;
  }

  /**
   * The table, each line indented by two spaces and ended by a newline. A column's width is its
   * widest cell, counted in characters; a column in {@code rightAligned} pads on the left.
   */
  String table(List<String> headers, List<List<String>> rows, List<Integer> rightAligned) {
    int columns = headers.size();
    rows = rows.stream().map(row -> row.stream().map(ConsoleTable::clean).toList()).toList();
    int[] widths = new int[columns];
    for (int c = 0; c < columns; c++) {
      widths[c] = headers.get(c).codePointCount(0, headers.get(c).length());
      for (List<String> row : rows) {
        widths[c] = Math.max(widths[c], row.get(c).codePointCount(0, row.get(c).length()));
      }
    }
    StringBuilder text = new StringBuilder();
    text.append(rule(widths, '┌', '┬', '┐'));
    text.append(row(widths, headers, rightAligned, true));
    text.append(rule(widths, '├', '┼', '┤'));
    for (List<String> row : rows) {
      text.append(row(widths, row, rightAligned, false));
    }
    text.append(rule(widths, '└', '┴', '┘'));
    return text.toString();
  }

  /**
   * {@code text} with each control character (C0 and C1, such as a line break or an escape) and
   * each line or paragraph separator replaced by a space.
   */
  static String oneLine(String text) {
    return text.replaceAll("[\\p{Cc}\\u2028\\u2029]", " ");
  }

  /** A cell on one line: control characters become a space, and over 60 characters is cut to 57. */
  private static String clean(String cell) {
    String line = oneLine(cell);
    return line.codePointCount(0, line.length()) > 60
        ? line.substring(0, line.offsetByCodePoints(0, 57)) + "..."
        : line;
  }

  private String rule(int[] widths, char left, char middle, char right) {
    StringBuilder line = new StringBuilder("  ").append(terminal ? left : '+');
    for (int c = 0; c < widths.length; c++) {
      line.append((terminal ? "─" : "-").repeat(widths[c] + 2));
      char corner = c == widths.length - 1 ? right : middle;
      line.append(terminal ? corner : '+');
    }
    return line.append('\n').toString();
  }

  private String row(int[] widths, List<String> cells, List<Integer> rightAligned, boolean header) {
    String bar = terminal ? "│" : "|";
    StringBuilder line = new StringBuilder("  ").append(bar);
    for (int c = 0; c < widths.length; c++) {
      String cell = cells.get(c);
      String pad = " ".repeat(widths[c] - cell.codePointCount(0, cell.length()));
      String shown = header ? dim(cell) : cell;
      line.append(' ')
          .append(rightAligned.contains(c) ? pad + shown : shown + pad)
          .append(' ')
          .append(bar);
    }
    return line.append('\n').toString();
  }
}
