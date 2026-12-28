import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import TablesList from './TablesList';
import RouteParams from '../../test/RouteParams';

jest.mock('axios', () => ({
  __esModule: true,
  default: { create: () => ({}) },
}));

const mockTables = {
  data: {
    tables: [
      {
        table_id: '1',
        catalog_name: 'team:blue',
        schema_name: 'a%41',
        name: 'issue#1',
        created_at: 0,
      },
    ],
  },
  isLoading: false,
};
jest.mock('../../hooks/tables', () => ({ useListTables: () => mockTables }));

it('opens a table whose names contain reserved URL characters', () => {
  render(
    <MemoryRouter>
      <Routes>
        <Route
          path="/"
          element={<TablesList catalog="team:blue" schema="a%41" />}
        />
        <Route path="/data/:catalog/:schema/:table" element={<RouteParams />} />
      </Routes>
    </MemoryRouter>,
  );

  fireEvent.click(screen.getByText('issue#1'));

  expect(JSON.parse(screen.getByTestId('params').textContent!)).toEqual({
    catalog: 'team:blue',
    schema: 'a%41',
    table: 'issue#1',
  });
});
