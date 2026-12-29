import { Typography } from 'antd';

interface CodeBoxProps {
  definition: string;
}

export default function CodeBox({ definition }: CodeBoxProps) {
  // Legacy single-line definitions encode line breaks as literal "\n" (even with trailing line
  // breaks, matching python_engine.py); in multiline definitions, "\n" is part of the code.
  const formatted = definition.replace(/[\r\n]+$/, '').includes('\n')
    ? definition
    : definition.replace(/\\n/g, '\n');

  return (
    <div>
      <Typography.Title level={5}>Definition</Typography.Title>
      <code
        style={{
          margin: 4,
          padding: 4,
          display: 'block',
          whiteSpace: 'pre-wrap',
          background: 'rgba(150, 150, 150, 0.1)',
          border: '1px solid lightgray',
          borderRadius: '3px',
        }}
      >
        {formatted}
      </code>
    </div>
  );
}
