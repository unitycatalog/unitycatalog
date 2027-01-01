package io.unitycatalog.server.persist.utils;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import java.util.Locale;
import java.util.Map;
import org.hibernate.Session;
import org.hibernate.exception.ConstraintViolationException;
import org.hibernate.exception.ConstraintViolationException.ConstraintKind;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

/** Turns a unique-constraint violation, found by a check-then-write race, into a conflict. */
public final class UniqueViolations {

  private UniqueViolations() {}

  /** The error that a create or rename gets when it loses a race to a unique key. */
  public record Conflict(ErrorCode errorCode, String message) {}

  /**
   * Writes the pending changes now, so a violation fails here and not at commit. A unique violation
   * of a constraint in {@code conflictByConstraint} (keyed by lower-case name) becomes that
   * constraint's {@link Conflict}; any other failure is rethrown. Hibernate marks the violation as
   * UNIQUE on H2 and MySQL but not on PostgreSQL, so SQLSTATE 23505 (unique violation on PostgreSQL
   * and H2) is checked as well.
   */
  public static void flushOrAlreadyExists(
      Session session, Map<String, Conflict> conflictByConstraint) {
    orAlreadyExists(session::flush, conflictByConstraint);
  }

  /**
   * Runs a write that can lose the race to a unique key, such as a bulk update, and turns the
   * violation into a conflict as {@link #flushOrAlreadyExists} does.
   */
  public static void orAlreadyExists(Runnable write, Map<String, Conflict> conflictByConstraint) {
    try {
      write.run();
    } catch (ConstraintViolationException e) {
      boolean isUnique = e.getKind() == ConstraintKind.UNIQUE || "23505".equals(e.getSQLState());
      String name = e.getConstraintName();
      if (name == null) {
        name = driverConstraintName(e);
      }
      if (isUnique && name != null) {
        String lowerName = name.toLowerCase(Locale.ROOT);
        for (Map.Entry<String, Conflict> constraint : conflictByConstraint.entrySet()) {
          if (lowerName.contains(constraint.getKey())) {
            Conflict conflict = constraint.getValue();
            throw new BaseException(conflict.errorCode(), conflict.message(), e);
          }
        }
      }
      throw e;
    }
  }

  /**
   * The constraint name from PostgreSQL's structured error fields. Hibernate parses it out of the
   * message text, which is localized, so on a server with a non-English {@code lc_messages} it
   * finds none.
   */
  private static String driverConstraintName(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof PSQLException psql) {
        ServerErrorMessage server = psql.getServerErrorMessage();
        return server == null ? null : server.getConstraint();
      }
    }
    return null;
  }
}
