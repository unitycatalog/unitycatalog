import { useParams } from 'react-router-dom';
import type { Params } from 'react-router-dom';

/**
 * Builds a UI route from its fixed `prefix` and the names in it, such as
 * `routePath('/data', catalog, schema)`. Each name is encoded as one path
 * segment, since a name can contain `#`, `?` or `%`, which would otherwise end
 * or change the path. `useNameParams` reads them back.
 */
export function routePath(
  prefix: string,
  ...names: (string | number | undefined)[]
): string {
  const segments = names.map((name) => encodeURIComponent(String(name)));
  return [prefix, ...segments].join('/');
}

/**
 * Reads the names that `routePath` put in the current route. The router turns
 * a literal `%2F` in a decoded param into `/`. A name cannot contain `/`, so
 * each one is turned back into the `%2F` it came from.
 */
export function useNameParams(): Readonly<Params<string>> {
  return Object.fromEntries(
    Object.entries(useParams()).map(([key, value]) => [
      key,
      value?.replace(/\//g, '%2F'),
    ]),
  );
}
