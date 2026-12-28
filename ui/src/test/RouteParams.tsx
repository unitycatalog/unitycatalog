import { useNameParams } from '../utils/routes';

/** Renders the names read from the current path, for tests. */
export default function RouteParams() {
  return <pre data-testid="params">{JSON.stringify(useNameParams())}</pre>;
}
