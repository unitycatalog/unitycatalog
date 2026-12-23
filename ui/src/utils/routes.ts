/**
 * Builds a UI route from its fixed `prefix` and the names in it, such as
 * `routePath('/data', catalog, schema)`. Each name is encoded as one path
 * segment, since a name can contain `#`, `?` or `%`, which would otherwise end
 * or change the path. The router decodes them again in `useParams`.
 */
export function routePath(
  prefix: string,
  ...names: (string | number | undefined)[]
): string {
  const segments = names.map((name) => encodeURIComponent(String(name)));
  return [prefix, ...segments].join('/');
}
