package io.unitycatalog.server.migrate;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import javax.sql.DataSource;

/**
 * Makes the constraint lookup of {@link DropRangeCheckMigration} work on H2 whatever the JVM's
 * default locale. H2's {@code LOWER()} follows that locale: in Turkish or Azerbaijani it turns the
 * I of UC_FUNCTIONS into a dotless i, so the lookup finds nothing and the step stops.
 *
 * <p>Released steps use that helper, so its SQL can't change. The connections given out here
 * replace its {@code LOWER()} call instead, which leaves the default locale, and with it every
 * other thread of the process, alone.
 */
final class LocaleIndependentLookups {

  /** The call as {@link DropRangeCheckMigration} writes it. */
  private static final String LOWER_TABLE_NAME = "LOWER(tc.table_name)";

  /** The same for the ASCII letters, which are the only ones in the names of the steps' tables. */
  private static final String TRANSLATE_TABLE_NAME =
      "TRANSLATE(tc.table_name, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')";

  private LocaleIndependentLookups() {}

  /** {@code h2}, with the lookup replaced in the statements that its connections prepare. */
  static DataSource on(DataSource h2) {
    return proxy(
        DataSource.class,
        (proxy, method, args) -> {
          Object result = method.invoke(h2, args);
          return result instanceof Connection connection ? on(connection) : result;
        });
  }

  private static Connection on(Connection h2) {
    return proxy(
        Connection.class,
        (proxy, method, args) -> {
          if (method.getName().equals("prepareStatement")) {
            args[0] = ((String) args[0]).replace(LOWER_TABLE_NAME, TRANSLATE_TABLE_NAME);
          }
          return method.invoke(h2, args);
        });
  }

  private static <T> T proxy(Class<T> type, InvocationHandler handler) {
    return type.cast(
        Proxy.newProxyInstance(
            LocaleIndependentLookups.class.getClassLoader(),
            new Class<?>[] {type},
            (proxy, method, args) -> {
              try {
                return handler.invoke(proxy, method, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            }));
  }
}
