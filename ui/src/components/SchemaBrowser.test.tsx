import { fireEvent, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import SchemaBrowser from './SchemaBrowser';
import RouteParams from '../test/RouteParams';

jest.mock('axios', () => ({
  __esModule: true,
  default: { create: () => ({}) },
}));

// Each hook returns the same object on every render, as react-query does, so
// the effects that rebuild the tree do not loop.
const mockNoData = { data: undefined };
const mockCatalogs = { data: { catalogs: [{ id: '1', name: 'team:blue' }] } };
const mockSchemas = {
  data: { schemas: [{ catalog_name: 'team:blue', name: 'sch:ema' }] },
};
jest.mock('../hooks/catalog', () => ({ useListCatalogs: () => mockCatalogs }));
jest.mock('../hooks/schemas', () => ({
  useListSchemas: ({ catalog_name }: { catalog_name?: string }) =>
    catalog_name === 'team:blue' ? mockSchemas : mockNoData,
}));
jest.mock('../hooks/tables', () => ({ useListTables: () => mockNoData }));
jest.mock('../hooks/volumes', () => ({ useListVolumes: () => mockNoData }));
jest.mock('../hooks/functions', () => ({ useListFunctions: () => mockNoData }));
jest.mock('../hooks/models', () => ({ useListModels: () => mockNoData }));
// SchemaDetails pulls in modals that import antd's ES module build, which jest
// under react-scripts cannot parse. The browser only reads its tab names.
jest.mock('../pages/SchemaDetails', () => ({ SchemaTabs: {} }));

it('opens a catalog and schema whose names contain a colon', () => {
  render(
    <MemoryRouter>
      <Routes>
        <Route path="/" element={<SchemaBrowser />} />
        <Route path="/data/:catalog/:schema" element={<RouteParams />} />
      </Routes>
    </MemoryRouter>,
  );

  // Expanding the catalog lists its schemas; the switcher icon is labelled.
  fireEvent.click(screen.getByRole('img', { name: 'down' }));
  fireEvent.click(screen.getByText('sch:ema'));

  expect(JSON.parse(screen.getByTestId('params').textContent!)).toEqual({
    catalog: 'team:blue',
    schema: 'sch:ema',
  });
});
