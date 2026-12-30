import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import TableDetails from './TableDetails';
import { routePath } from '../utils/routes';

const mockRequest = jest.fn();
jest.mock('axios', () => ({
  __esModule: true,
  default: {
    create: () => ({ request: (config: unknown) => mockRequest(config) }),
  },
}));
// These pull in modals that import antd's ES module build, which jest under
// react-scripts cannot parse. The request is sent without them.
jest.mock('../components/tables/ColumnsList', () => () => null);
jest.mock('../components/tables/TablesSidebar', () => () => null);
jest.mock('../components/tables/TableActionsDropdown', () => () => null);

it.each([
  ['topic%2Fnotes', 'topic%252Fnotes'],
  ['topic%2fnotes', 'topic%252fnotes'],
  ['issue#1', 'issue%231'],
])('requests the table %s by its exact name', async (table, encoded) => {
  mockRequest.mockReset().mockResolvedValue({ data: {} });
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[routePath('/data', 'c', 's', table)]}>
        <Routes>
          <Route
            path="/data/:catalog/:schema/:table"
            element={<TableDetails />}
          />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );

  await waitFor(() =>
    expect(mockRequest).toHaveBeenCalledWith(
      expect.objectContaining({
        url: `/tables/c.s.${encoded}`,
        method: 'get',
      }),
    ),
  );
});
