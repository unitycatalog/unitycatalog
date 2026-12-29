import React from 'react';
import { render, screen } from '@testing-library/react';
import CodeBox from './CodeBox';

const exactNormalizer = (text: string) => text;

describe('CodeBox', () => {
  test('preserves newlines, indentation, and inner escaped newline literals in multi-line definitions', () => {
    const definition = 'def format_lines(items):\n    return "\\n".join(items)';

    render(<CodeBox definition={definition} />);

    const code = screen.getByText(definition, { normalizer: exactNormalizer });
    expect(code).toBeInTheDocument();
    expect(code).toHaveTextContent(definition, { normalizeWhitespace: false });
    expect(code).not.toContainHTML('<br />');
  });

  test('preserves newlines and inner escaped newline literals in multiline definitions ending with a newline', () => {
    const definition =
      'def format_lines(items):\n    return "\\n".join(items)\n';

    render(<CodeBox definition={definition} />);

    const code = screen.getByText(definition, { normalizer: exactNormalizer });
    expect(code).toBeInTheDocument();
    expect(code).toHaveTextContent(definition, { normalizeWhitespace: false });
    expect(code).not.toContainHTML('<br />');
  });

  test('expands legacy single-line escaped newline definitions onto separate lines', () => {
    render(<CodeBox definition={'g = s.lower()\\nreturn g'} />);

    const code = screen.getByText('g = s.lower()\nreturn g', {
      normalizer: exactNormalizer,
    });
    expect(code).toBeInTheDocument();
    expect(code).toHaveTextContent('g = s.lower()\nreturn g', {
      normalizeWhitespace: false,
    });
  });

  test('expands all escaped newlines in legacy single-line definitions', () => {
    render(<CodeBox definition={'a\\nb\\nc'} />);

    const code = screen.getByText('a\nb\nc', {
      normalizer: exactNormalizer,
    });
    expect(code).toBeInTheDocument();
    expect(code).toHaveTextContent('a\nb\nc', {
      normalizeWhitespace: false,
    });
  });

  test.each([
    ['LF', 'b = a + 1\\nreturn b\n', 'b = a + 1\nreturn b\n'],
    ['CRLF', 'b = a + 1\\nreturn b\r\n', 'b = a + 1\nreturn b\r\n'],
  ])(
    'expands legacy single-line definitions ending with a real %s while preserving it',
    (_label, input, expected) => {
      render(<CodeBox definition={input} />);

      const code = screen.getByText(expected, { normalizer: exactNormalizer });
      expect(code).toBeInTheDocument();
      expect(code).toHaveTextContent(expected, {
        normalizeWhitespace: false,
      });
      expect(code).not.toContainHTML('<br />');
    },
  );

  test('expands quoted escaped newlines in legacy single-line definitions', () => {
    render(<CodeBox definition={'return "a\\nb"'} />);

    const code = screen.getByText('return "a\nb"', {
      normalizer: exactNormalizer,
    });
    expect(code).toBeInTheDocument();
    expect(code).toHaveTextContent('return "a\nb"', {
      normalizeWhitespace: false,
    });
  });

  test('renders an empty code block when definition is empty', () => {
    render(<CodeBox definition="" />);

    const code = screen.getByText('', {
      selector: 'code',
      normalizer: exactNormalizer,
    });
    expect(code).toBeInTheDocument();
    expect(code).toHaveTextContent('', { normalizeWhitespace: false });
    expect(code).toBeEmptyDOMElement();
  });

  test('applies whiteSpace pre-wrap on the code container', () => {
    render(<CodeBox definition="return 1" />);

    expect(screen.getByText('return 1')).toHaveStyle({
      whiteSpace: 'pre-wrap',
    });
  });
});
