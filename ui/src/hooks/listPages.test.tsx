import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import { CLIENT } from '../context/client';
import { useListCatalogs } from './catalog';
import { useListModelVersions } from './models';
import { useListTables } from './tables';

jest.mock('axios', () => ({
  create: () => ({ request: jest.fn() }),
}));

// Answers like the server: one item per page, a next_page_token until the last page.
function serveTwoPages(key: string, names: [string, string]) {
  const request = CLIENT.request as jest.Mock;
  request.mockReset();
  request.mockImplementation(async ({ params }) => ({
    data: params?.page_token
      ? { [key]: [{ name: names[1], version: 2 }] }
      : {
          [key]: [{ name: names[0], version: 1 }],
          next_page_token: 'page-2',
        },
  }));
  return request;
}

function renderWithClient(ui: JSX.Element) {
  render(
    <QueryClientProvider client={new QueryClient()}>{ui}</QueryClientProvider>,
  );
}

function Catalogs() {
  const { data } = useListCatalogs();
  return <>{data?.catalogs?.map(({ name }) => name).join(' ')}</>;
}

function Tables() {
  const { data } = useListTables({ catalog_name: 'cat', schema_name: 'sch' });
  return <>{data?.tables?.map(({ name }) => name).join(' ')}</>;
}

function Versions() {
  const { data } = useListModelVersions({ full_name: 'cat.sch.model' });
  return (
    <>{data?.model_versions?.map(({ version }) => `v${version}`).join(' ')}</>
  );
}

test('lists catalogs from every page', async () => {
  const request = serveTwoPages('catalogs', ['first', 'second']);
  renderWithClient(<Catalogs />);
  await screen.findByText('first second');
  expect(request).toHaveBeenLastCalledWith(
    expect.objectContaining({
      url: '/catalogs',
      params: { page_token: 'page-2' },
    }),
  );
});

test('lists tables from every page', async () => {
  const request = serveTwoPages('tables', ['first', 'second']);
  renderWithClient(<Tables />);
  await screen.findByText('first second');
  expect(request).toHaveBeenLastCalledWith(
    expect.objectContaining({
      url: '/tables',
      params: {
        catalog_name: 'cat',
        schema_name: 'sch',
        page_token: 'page-2',
      },
    }),
  );
});

test('lists model versions from every page', async () => {
  serveTwoPages('model_versions', ['model', 'model']);
  renderWithClient(<Versions />);
  await screen.findByText('v1 v2');
});
