import { useParams } from 'react-router-dom';

/** Renders the params the router read from the current path, for tests. */
export default function RouteParams() {
  return <pre data-testid="params">{JSON.stringify(useParams())}</pre>;
}
