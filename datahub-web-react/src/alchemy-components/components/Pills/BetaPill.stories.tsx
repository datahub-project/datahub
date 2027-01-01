import { BADGE } from '@geometricpanda/storybook-addon-badges';
import type { Meta, StoryObj } from '@storybook/react';
import React from 'react';

import { BetaPill } from '@components/components/Pills/BetaPill';

const meta = {
    title: 'Components / BetaPill',
    component: BetaPill,
    parameters: {
        layout: 'centered',
        badges: [BADGE.EXPERIMENTAL],
        docs: {
            subtitle:
                'Marks a feature as Beta. The label is translated from one key (alchemy:pill.beta), and the size (xs) and color (primary) are fixed so every Beta marker looks the same. For a slot that only takes a string, such as a tab or nav item pill label, use the useBetaLabel hook.',
        },
    },
} satisfies Meta<typeof BetaPill>;

export default meta;

type Story = StoryObj<typeof meta>;

export const Default: Story = {
    render: () => <BetaPill />,
};

export const NextToATitle: Story = {
    render: () => (
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <span>Proposal notifications</span>
            <BetaPill />
        </div>
    ),
};
