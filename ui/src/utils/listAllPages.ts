/**
 * Fetches every page of a Unity Catalog list endpoint and returns the first response with the items
 * of all pages under `key`. The server returns at most 100 items per page, so reading only the
 * first page would silently hide the rest.
 */
export async function listAllPages<
  Key extends string,
  Page extends { next_page_token?: string } & { [K in Key]?: unknown[] },
>(key: Key, fetchPage: (pageToken?: string) => Promise<Page>): Promise<Page> {
  const first = await fetchPage();
  const items: unknown[] = [...(first[key] ?? [])];
  const seen = new Set<string>();
  let pageToken = first.next_page_token;
  while (pageToken) {
    if (seen.has(pageToken)) {
      throw new Error('Unity Catalog returned a repeated page token');
    }
    seen.add(pageToken);
    const page = await fetchPage(pageToken);
    items.push(...(page[key] ?? []));
    pageToken = page.next_page_token;
  }
  return { ...first, [key]: items, next_page_token: undefined };
}
