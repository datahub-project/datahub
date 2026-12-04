import { Text, Tooltip, spacing } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useOkfActor } from '@app/entityV2/document/okf/OkfFrontmatterCard.hooks';
import {
    OkfFrontmatterEntry,
    OkfValue,
    flattenOkfEntries,
    formatOkfScalar,
    getOkfActorName,
    isPlainObject,
    parseOkfTimestamp,
    toOkfTitleCase,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';
import { HoverCardOwnershipRole } from '@app/sharedV2/hoverCard/EntityHoverCard';
import ActorPill from '@app/sharedV2/owners/ActorPill';
import { toLocalDateString } from '@app/sharedV2/time/timeUtils';

// Items flow side by side and wrap onto new rows, like the metadata row in the document header.
const List = styled.dl`
    display: flex;
    flex-wrap: wrap;
    column-gap: ${spacing.lg};
    row-gap: ${spacing.sm};
    margin: 0;
`;

// Each label sits just above its value. The 2px keeps the Verified By pill's border off its label.
const Item = styled.div`
    display: flex;
    flex-direction: column;
    gap: 2px;
    min-width: 0;
`;

const Value = styled.dd`
    margin: 0;
    overflow-wrap: anywhere;
`;

const ValueList = styled.ul`
    margin: 0;
    padding-left: ${spacing.md};
`;

// ActorPill's border and padding put its name 4px below where plain text values sit. Pull it up 3px: the name
// lines up with the values beside it to within a pixel, and the pill's border stays clear of the label above.
const PillAlign = styled.span`
    display: inline-flex;
    margin-top: -3px;
`;

const TooltipLines = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.xxsm};
`;

function formatOkfDisplayValue(value: OkfValue): string {
    if (typeof value === 'string') {
        const time = parseOkfTimestamp(value);
        if (time !== undefined) return toLocalDateString(time);
        return getOkfActorName(value);
    }
    if (Array.isArray(value)) return value.length ? value.map(formatOkfDisplayValue).join(', ') : '—';
    if (isPlainObject(value)) {
        const parts = Object.entries(value).map(
            ([key, nested]) => `${toOkfTitleCase(key)}: ${formatOkfDisplayValue(nested)}`,
        );
        return parts.length ? parts.join(', ') : '—';
    }
    return formatOkfScalar(value);
}

function OkfValueView({ value }: { value: OkfValue }) {
    if (Array.isArray(value) && value.some((item) => isPlainObject(item) || Array.isArray(item))) {
        return (
            <ValueList>
                {value.map((item, index) => (
                    // eslint-disable-next-line react/no-array-index-key -- frontmatter list items have no identity
                    <li key={index}>
                        <Text type="span" size="sm" color="text">
                            {formatOkfDisplayValue(item)}
                        </Text>
                    </li>
                ))}
            </ValueList>
        );
    }
    return (
        <Text type="span" size="sm" color="text">
            {formatOkfDisplayValue(value)}
        </Text>
    );
}

/** An item the card adds ahead of the frontmatter fields, laid out the same way. */
export type OkfLeadingItem = {
    key: string;
    label: string;
    content: React.ReactNode;
    dataTestId?: string;
};

type Props = {
    entries: OkfFrontmatterEntry[];
    leadingItems?: OkfLeadingItem[];
    dataTestId?: string;
};

function OkfItem({ label, children, dataTestId }: { label: string; children: React.ReactNode; dataTestId?: string }) {
    return (
        <Item data-testid={dataTestId}>
            <dt>
                <Text type="span" size="sm" weight="bold" color="text">
                    {label}
                </Text>
            </dt>
            <Value>{children}</Value>
        </Item>
    );
}

export function OkfEntriesTable({ entries, leadingItems = [], dataTestId }: Props) {
    return (
        <List data-testid={dataTestId}>
            {leadingItems.map((item) => (
                <OkfItem key={item.key} label={item.label} dataTestId={item.dataTestId}>
                    {item.content}
                </OkfItem>
            ))}
            {flattenOkfEntries(entries).map(({ key, value }) => (
                <OkfItem key={key} label={toOkfTitleCase(key)}>
                    <OkfValueView value={value} />
                </OkfItem>
            ))}
        </List>
    );
}

type ActorPillProps = {
    actor: string;
    /** What the actor did on this document, e.g. "Verified on" + a date; shown on hover. */
    role?: HoverCardOwnershipRole;
    dataTestId?: string;
};

/**
 * An OKF actor as the app's user pill. A DataHub user links to their profile and gets the usual hover card, with
 * `role` as one of its sections. Anyone else gets a tooltip saying they aren't in DataHub, plus the role.
 */
export function OkfActorPill({ actor, role, dataTestId }: ActorPillProps) {
    const { t } = useTranslation('entity.types');
    const { user, inDataHub } = useOkfActor(actor);
    const pill = (
        <PillAlign data-testid={dataTestId} data-in-datahub={inDataHub}>
            <ActorPill actor={user} hideLink={!inDataHub} hideHoverCard={!inDataHub} ownershipRole={role} />
        </PillAlign>
    );
    if (inDataHub) return pill;
    return (
        <Tooltip
            title={
                <TooltipLines>
                    <span>{t('document.okf.verifierNotInDataHub', { name: user.username })}</span>
                    {role && <span>{[role.name, role.description].filter(Boolean).join(' ')}</span>}
                </TooltipLines>
            }
        >
            {pill}
        </Tooltip>
    );
}
