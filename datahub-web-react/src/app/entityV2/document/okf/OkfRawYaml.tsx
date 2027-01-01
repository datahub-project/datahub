import React from 'react';

import { CodeBlock } from '@components/components/CodeBlock';

type Props = {
    raw: string;
};

/** Loaded lazily from OkfFrontmatterCard so the syntax highlighter stays out of the entity page bundle. */
export default function OkfRawYaml({ raw }: Props) {
    return <CodeBlock code={raw} language="yaml" isReadOnly showLineNumbers={false} data-testid="okf-raw-yaml" />;
}
