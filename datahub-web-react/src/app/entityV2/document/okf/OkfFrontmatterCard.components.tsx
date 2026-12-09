import { Button, Link, Text, Tooltip, spacing } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';
import styled from 'styled-components';

import { OkfReferenceResolver, useOkfActor } from '@app/entityV2/document/okf/OkfFrontmatterCard.hooks';
import {
    OkfFrontmatterEntry,
    OkfValue,
    flattenOkfEntries,
    formatOkfDate,
    formatOkfScalar,
    getOkfActorName,
    getOkfReferenceKind,
    isOkfActorKey,
    isOkfPerson,
    isPlainObject,
    parseOkfTimestamp,
    toOkfTitleCase,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';
import RelatedEntityPill from '@app/entityV2/document/summary/RelatedEntityPill';
import { HoverCardOwnershipRole } from '@app/sharedV2/hoverCard/EntityHoverCard';
import ActorPill from '@app/sharedV2/owners/ActorPill';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity } from '@types';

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

// How many items of a list show before the "+N more" toggle.
const OKF_LIST_PREVIEW_COUNT = 2;
// How many characters of a long text value show before "Show more".
const OKF_TEXT_PREVIEW_LENGTH = 240;

// Sits inline after the last item, at the same size as the values around it.
const ListToggle = styled(Button)`
    display: inline;
    font-size: inherit;
`;

const StackedValues = styled.div`
    display: flex;
    flex-direction: column;
`;

// ActorPill's border and padding put its name 4px below where plain text values sit. Pull it up 3px: the name
// lines up with the values beside it to within a pixel, and the pill's border stays clear of the label above.
const PillAlign = styled.span`
    display: inline-flex;
    margin-top: -3px;
`;

const MutedText = styled.span`
    color: ${(props) => props.theme.colors.textTertiary};
`;

const PillRow = styled.span`
    display: inline-flex;
    flex-wrap: wrap;
    align-items: center;
    gap: ${spacing.xxsm};
`;

const TooltipLines = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.xxsm};
`;

// Values show as written. Only actor fields (see formatOkfActor) drop the `human:` / `agent:` prefix.
function formatOkfString(value: string): string {
    const time = parseOkfTimestamp(value);
    return time !== undefined ? formatOkfDate(time) : value;
}

function joinWithCommas(nodes: React.ReactNode[]): React.ReactNode[] {
    return nodes.flatMap((node, index) => (index === 0 ? [node] : [', ', node]));
}

// Routes inside the app without a full reload; modifier clicks still open a new tab.
function InAppLink({ to, children }: { to: string; children: React.ReactNode }) {
    const history = useHistory();
    const onClick = (event: React.MouseEvent<HTMLAnchorElement>) => {
        if (event.metaKey || event.ctrlKey || event.shiftKey || event.button !== 0) return;
        event.preventDefault();
        history.push(to);
    };
    return (
        <Link href={to} target="_self" rel={undefined} onClick={onClick}>
            {children}
        </Link>
    );
}

// A reference DataHub has nothing for: kept visible, but muted and explained, so it doesn't read as a plain value.
function MissingReference({ value }: { value: string }) {
    const { t } = useTranslation('entity.types');
    return (
        <Tooltip title={t('document.okf.referenceNotFound', { value })}>
            <MutedText data-testid="okf-missing-reference">{value}</MutedText>
        </Tooltip>
    );
}

function OkfStringValue({ value, references }: { value: string; references: OkfReferenceResolver }) {
    const text = value.trim();
    if (getOkfReferenceKind(text) === 'url') return <Link href={text}>{text}</Link>;
    const entity = references.resolve(text);
    if (entity) return <RelatedEntityPill entity={entity} size="sm" />;
    if (references.isMissing(text)) return <MissingReference value={text} />;
    return <OkfLongText text={formatOkfString(text)} />;
}

// Long free text is clipped like long lists, so one paragraph can't take over the card.
function OkfLongText({ text }: { text: string }) {
    const { t } = useTranslation('entity.types');
    const [expanded, setExpanded] = useState(false);
    if (text.length <= OKF_TEXT_PREVIEW_LENGTH) return <>{text}</>;
    return (
        <>
            {expanded ? text : `${text.slice(0, OKF_TEXT_PREVIEW_LENGTH).trimEnd()}…`}{' '}
            <ListToggle
                variant="link"
                size="sm"
                onClick={() => setExpanded((value) => !value)}
                data-testid="okf-text-toggle"
            >
                {expanded ? t('document.okf.showLess') : t('document.okf.showMoreText')}
            </ListToggle>
        </>
    );
}

const NAME_KEYS = ['name', 'title', 'label'];

type NamedLinkTarget = { name: string; url: string } | { name: string; entity: Entity };

/**
 * An object that is just a name and one link (`{ name: Finance policy, url: https://… }`, or a reference to
 * another concept DataHub has) shows as the name, linked. Returns undefined for any other object.
 */
function getNamedLink(value: Record<string, OkfValue>, references: OkfReferenceResolver): NamedLinkTarget | undefined {
    const entries = Object.entries(value);
    const nameKey = NAME_KEYS.find((key) => typeof value[key] === 'string');
    if (!nameKey || entries.length !== 2) return undefined;
    const target = entries.find(([key]) => key !== nameKey)?.[1];
    if (typeof target !== 'string') return undefined;
    const name = value[nameKey] as string;
    if (getOkfReferenceKind(target) === 'url') return { name, url: target.trim() };
    const entity = references.resolve(target);
    return entity ? { name, entity } : undefined;
}

function OkfNamedLink({ link }: { link: NamedLinkTarget }) {
    const entityRegistry = useEntityRegistry();
    if ('url' in link) return <Link href={link.url}>{link.name}</Link>;
    return <InAppLink to={entityRegistry.getEntityUrl(link.entity.type, link.entity.urn)}>{link.name}</InAppLink>;
}

// Who generated or verified something: a person or a system, shown by name and never looked up as a reference.
function formatOkfActor(value: OkfValue): string {
    if (typeof value === 'string') return getOkfActorName(value);
    if (Array.isArray(value) && value.length) return value.map(formatOkfActor).join(', ');
    return formatOkfScalar(value);
}

function OkfActorText({ value }: { value: OkfValue }) {
    return (
        <Text type="span" size="sm" color="text">
            {formatOkfActor(value)}
        </Text>
    );
}

/** A value on one line: list items and object entries are comma-separated, and each string may be a link. */
function OkfInlineValue({ value, references }: { value: OkfValue; references: OkfReferenceResolver }) {
    if (typeof value === 'string') return <OkfStringValue value={value} references={references} />;
    if (Array.isArray(value)) {
        if (!value.length) return <>—</>;
        return <OkfInlineList value={value} references={references} />;
    }
    if (isPlainObject(value)) {
        const parts = Object.entries(value);
        if (!parts.length) return <>—</>;
        const namedLink = getNamedLink(value, references);
        if (namedLink) return <OkfNamedLink link={namedLink} />;
        return (
            <>
                {joinWithCommas(
                    parts.map(([key, nested]) => (
                        <React.Fragment key={key}>
                            {toOkfTitleCase(key)}:{' '}
                            {isOkfActorKey(key) ? (
                                formatOkfActor(nested)
                            ) : (
                                <OkfInlineValue value={nested} references={references} />
                            )}
                        </React.Fragment>
                    )),
                )}
            </>
        );
    }
    return <>{formatOkfScalar(value)}</>;
}

function OkfValueView({ value, references }: { value: OkfValue; references: OkfReferenceResolver }) {
    // Lists read the same everywhere: comma-separated on one line. Only a list of objects that don't reduce to a
    // single link (several keys each) goes one per line, since commas inside an item would blur where it ends.
    const stacked =
        Array.isArray(value) &&
        value.some((item) => Array.isArray(item) || (isPlainObject(item) && !getNamedLink(item, references)));
    if (stacked) return <OkfStackedList value={value as OkfValue[]} references={references} />;
    return (
        <Text type="span" size="sm" color="text">
            <OkfInlineValue value={value} references={references} />
        </Text>
    );
}

/**
 * A long list shows its first few items and a "+N more" toggle, so one big frontmatter list can't push the rest of
 * the card (and the document) off screen. View raw YAML still shows everything.
 */
function useListPreview<T>(items: T[]) {
    const [expanded, setExpanded] = useState(false);
    const hiddenCount = items.length - OKF_LIST_PREVIEW_COUNT;
    const visible = expanded || hiddenCount <= 0 ? items : items.slice(0, OKF_LIST_PREVIEW_COUNT);
    return { visible, hiddenCount, expanded, toggle: () => setExpanded((value) => !value) };
}

function OkfListToggle({
    hiddenCount,
    expanded,
    onToggle,
}: {
    hiddenCount: number;
    expanded: boolean;
    onToggle: () => void;
}) {
    const { t } = useTranslation('entity.types');
    if (hiddenCount <= 0) return null;
    return (
        <ListToggle variant="link" size="sm" onClick={onToggle} data-testid="okf-list-toggle">
            {expanded ? t('document.okf.showLess') : t('document.okf.showMore', { count: hiddenCount })}
        </ListToggle>
    );
}

function OkfInlineList({ value, references }: { value: OkfValue[]; references: OkfReferenceResolver }) {
    const { visible, hiddenCount, expanded, toggle } = useListPreview(value);
    const items = visible.map((item, index) => (
        // eslint-disable-next-line react/no-array-index-key -- frontmatter list items have no identity
        <OkfInlineValue key={index} value={item} references={references} />
    ));
    const toggleControl = <OkfListToggle hiddenCount={hiddenCount} expanded={expanded} onToggle={toggle} />;
    // Entity pills already read as separate items, so a list with any pills wraps as a row with no commas.
    const hasPill = value.some((item) => typeof item === 'string' && !!references.resolve(item));
    if (hasPill) {
        return (
            <PillRow>
                {items}
                {toggleControl}
            </PillRow>
        );
    }
    return (
        <>
            {joinWithCommas(items)}
            {hiddenCount > 0 && ' '}
            {toggleControl}
        </>
    );
}

function OkfStackedList({ value, references }: { value: OkfValue[]; references: OkfReferenceResolver }) {
    const { visible, hiddenCount, expanded, toggle } = useListPreview(value);
    return (
        <StackedValues>
            {visible.map((item, index) => (
                // eslint-disable-next-line react/no-array-index-key -- frontmatter list items have no identity
                <Text key={index} type="span" size="sm" color="text">
                    <OkfInlineValue value={item} references={references} />
                </Text>
            ))}
            <span>
                <OkfListToggle hiddenCount={hiddenCount} expanded={expanded} onToggle={toggle} />
            </span>
        </StackedValues>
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
    references: OkfReferenceResolver;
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

export function OkfEntriesTable({ entries, references, leadingItems = [], dataTestId }: Props) {
    return (
        <List data-testid={dataTestId}>
            {leadingItems.map((item) => (
                <OkfItem key={item.key} label={item.label} dataTestId={item.dataTestId}>
                    {item.content}
                </OkfItem>
            ))}
            {flattenOkfEntries(entries).map(({ key, value }) => (
                <OkfItem key={key} label={toOkfTitleCase(key)}>
                    {isOkfActorKey(key) ? (
                        <OkfActorText value={value} />
                    ) : (
                        <OkfValueView value={value} references={references} />
                    )}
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
 * An OKF actor as the app's user pill. A system actor is plain text instead. A DataHub user links to their profile and gets the usual hover card, with
 * `role` as one of its sections. Anyone else gets a tooltip saying they aren't in DataHub, plus the role.
 */
export function OkfActorPill({ actor, role, dataTestId }: ActorPillProps) {
    if (!isOkfPerson(actor)) return <OkfSystemActor actor={actor} role={role} dataTestId={dataTestId} />;
    return <OkfPersonPill actor={actor} role={role} dataTestId={dataTestId} />;
}

/** A system (`process:nightly`) did it: no user pill, just its name, with the role on hover. */
function OkfSystemActor({ actor, role, dataTestId }: ActorPillProps) {
    const text = (
        <Text type="span" size="sm" color="text" data-testid={dataTestId} data-in-datahub={false}>
            {getOkfActorName(actor)}
        </Text>
    );
    if (!role) return text;
    return <Tooltip title={[role.name, role.description].filter(Boolean).join(' ')}>{text}</Tooltip>;
}

function OkfPersonPill({ actor, role, dataTestId }: ActorPillProps) {
    const { t } = useTranslation('entity.types');
    const { user, inDataHub, checked } = useOkfActor(actor);
    const pill = (
        <PillAlign data-testid={dataTestId} data-in-datahub={inDataHub}>
            <ActorPill actor={user} hideLink={!inDataHub} hideHoverCard={!inDataHub} ownershipRole={role} />
        </PillAlign>
    );
    if (inDataHub) return pill;
    const roleText = role && [role.name, role.description].filter(Boolean).join(' ');
    // Say they aren't in DataHub only once the lookup answered; while it runs, or if it failed, show just the role.
    if (!checked) return roleText ? <Tooltip title={roleText}>{pill}</Tooltip> : pill;
    return (
        <Tooltip
            title={
                <TooltipLines>
                    <span>{t('document.okf.verifierNotInDataHub', { name: user.username })}</span>
                    {roleText && <span>{roleText}</span>}
                </TooltipLines>
            }
        >
            {pill}
        </Tooltip>
    );
}
