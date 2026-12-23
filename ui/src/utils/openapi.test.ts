import type { AxiosInstance } from 'axios';
import { fillPathParams, route } from './openapi';

// Jest under react-scripts cannot parse axios's ES module build. These tests
// pass their own client, so the default export is never called.
jest.mock('axios', () => ({ __esModule: true, default: {} }));

describe('fillPathParams', () => {
  it.each([
    ['c.s.issue#1', '/tables/c.s.issue%231'],
    ['c.s.a?b', '/tables/c.s.a%3Fb'],
    ['c.s.a%41', '/tables/c.s.a%2541'],
    // String.replace would read "$$" as "$" and "$&" as the matched text.
    ['c.s.x$$y', '/tables/c.s.x%24%24y'],
    ['c.s.x$&y', '/tables/c.s.x%24%26y'],
  ])('encodes %s', (fullName, expected) => {
    expect(fillPathParams('/tables/{full_name}', { full_name: fullName })).toBe(
      expected,
    );
  });
});

describe('route', () => {
  it('deletes exactly the named table', async () => {
    const request = jest.fn().mockResolvedValue({ data: {} });
    await (route as any)({
      client: { request } as unknown as AxiosInstance,
      request: {
        path: '/tables/{full_name}',
        method: 'delete',
        params: { paths: { full_name: 'c.s.x$$y' } },
      },
    }).call();
    expect(request).toHaveBeenCalledWith(
      expect.objectContaining({
        url: '/tables/c.s.x%24%24y',
        method: 'delete',
      }),
    );
  });
});
