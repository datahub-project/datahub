import type { Meta, StoryObj } from '@storybook/react';

import { MermaidDiagram } from '@components/components/MermaidDiagram/MermaidDiagram';

const FLOWCHART = `graph LR
    orders[Orders] --> revenue[Daily revenue]
    customers[Customers] --> revenue
    revenue --> dashboard[Revenue dashboard]`;

const SEQUENCE = `sequenceDiagram
    participant Source
    participant DataHub
    Source->>DataHub: Emit metadata
    DataHub-->>Source: Acknowledge`;

const meta = {
    title: 'Components / MermaidDiagram',
    component: MermaidDiagram,
    parameters: {
        layout: 'padded',
        docs: {
            subtitle:
                'Renders mermaid source as a diagram. Shows the fallback, or the source as text, while it loads and when the source does not parse.',
        },
    },
    argTypes: {
        content: {
            description: 'The mermaid source',
            control: { type: 'text' },
        },
        fallback: {
            description: 'Shown while the diagram renders and when the source does not parse',
            table: { defaultValue: { summary: 'the source as text' } },
        },
    },
    args: { content: FLOWCHART },
} satisfies Meta<typeof MermaidDiagram>;

export default meta;

type Story = StoryObj<typeof meta>;

export const sandbox: Story = {
    tags: ['dev'],
};

export const sequenceDiagram: Story = {
    args: { content: SEQUENCE },
};

export const invalidSource: Story = {
    args: { content: 'graph TD; A -->' },
};
