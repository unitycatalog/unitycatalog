import { Typography } from 'antd';
import React from 'react';

interface CodeBoxProps {
  definition: string;
}

export default function CodeBox({ definition }: CodeBoxProps) {
  const formatted = definition.includes('\n')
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
