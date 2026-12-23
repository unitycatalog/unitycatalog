import { matchRoutes } from 'react-router-dom';
import { routePath } from './routes';

describe('routePath', () => {
  it.each(['issue#1', 'a?b', 'a%41', 'x$$y', 'team:blue', 'Grüße'])(
    'keeps %s as one segment that the router reads back unchanged',
    (name) => {
      const path = routePath('/data', name, 'schema', name);
      // matchRoutes is what useParams reads from.
      const [match] = matchRoutes(
        [{ path: '/data/:catalog/:schema/:table' }],
        path,
      )!;
      expect(match.params).toEqual({
        catalog: name,
        schema: 'schema',
        table: name,
      });
    },
  );

  it('encodes a model version route', () => {
    expect(routePath('/models', 'c', 's', 'm#1', 'versions', 2)).toBe(
      '/models/c/s/m%231/versions/2',
    );
  });
});
