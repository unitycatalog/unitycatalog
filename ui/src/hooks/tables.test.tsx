import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import { CLIENT } from '../context/client';
import { useGetTable, useListTables } from './tables';

jest.mock('axios', () => ({
  create: () => ({ request: jest.fn() }),
}));

function TableQueries() {
  const list = useListTables({ catalog_name: 'cat', schema_name: 'sch' });
  const detail = useGetTable({ full_name: 'cat.sch.sales' });
  return (
    <>
      {list.data?.tables?.[0].name} {detail.data?.columns?.[0].name}
    </>
  );
}

test('only the table list omits columns and properties', async () => {
  const request = CLIENT.request as jest.Mock;
  request.mockImplementation(async ({ url }) => ({
    data:
      url === '/tables'
        ? { tables: [{ name: 'sales' }] }
        : { columns: [{ name: 'amount' }] },
  }));
  const client = new QueryClient();

  render(
    <QueryClientProvider client={client}>
      <TableQueries />
    </QueryClientProvider>,
  );
  await screen.findByText('sales amount');
  expect(request).toHaveBeenCalledWith(
    expect.objectContaining({
      url: '/tables',
      params: {
        catalog_name: 'cat',
        schema_name: 'sch',
        omit_columns: true,
        omit_properties: true,
      },
    }),
  );
  expect(request).toHaveBeenCalledWith(
    expect.objectContaining({
      url: '/tables/cat.sch.sales',
      params: undefined,
    }),
  );
});
