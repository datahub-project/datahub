import type { MFEConfig } from '@app/mfeframework/mfeConfigLoader';
import { getPlacement } from '@app/mfeframework/slots/slotPlacement';
import {
    EntityDetailTabContextV1,
    EntityRegionContextV1,
    EntityRegionSlotId,
    HomeTileContextV1,
    MFESlotId,
    NavPageContextV1,
    SchemaFieldDrawerContextV1,
    SlotContext,
} from '@app/mfeframework/slots/slotTypes';

/**
 * Everything the host can offer a slot context builder. Each builder takes only what its slot's
 * contract version actually declares and ignores the rest.
 */
export type SlotContextBuilderArgs = {
    /** URN of the entity the page is showing (entity-scoped slots only). */
    urn?: string;
    /** GraphQL `EntityType` name of the page (entity-scoped slots only). */
    entityType?: string;
    /** The authenticated viewer, when known. */
    principal?: { user: string };
    /** The column a field-scoped slot is showing (schemaField.drawer.section only). */
    fieldPath?: string;
    /** In-app navigation without a page reload (home.tile only). */
    navigate?: (path: string) => void;
};

/** Returns `null` when the host lacks something the contract requires, so the MFE is not mounted. */
export type SlotContextBuilder = (args: SlotContextBuilderArgs) => SlotContext | null;

function buildNavPageContextV1({ principal }: SlotContextBuilderArgs): NavPageContextV1 {
    return {
        slot: 'nav.page',
        contractVersion: '1.0.0',
        ...(principal ? { principal } : {}),
    };
}

function buildEntityDetailTabContextV1({
    urn,
    entityType,
    principal,
}: SlotContextBuilderArgs): EntityDetailTabContextV1 | null {
    // The entity is the one thing this contract promises, so never hand over a placeholder identity.
    if (!urn || !entityType) return null;
    return {
        slot: 'entity.detail.tab',
        contractVersion: '1.0.0',
        entity: { urn, type: entityType },
        ...(principal ? { principal } : {}),
    };
}

function buildEntityRegionContextV1(
    slot: EntityRegionSlotId,
): (args: SlotContextBuilderArgs) => EntityRegionContextV1 | null {
    return ({ urn, entityType, principal }) => {
        if (!urn || !entityType) return null;
        return {
            slot,
            contractVersion: '1.0.0',
            entity: { urn, type: entityType },
            ...(principal ? { principal } : {}),
        };
    };
}

function buildSchemaFieldDrawerContextV1({
    urn,
    entityType,
    principal,
    fieldPath,
}: SlotContextBuilderArgs): SchemaFieldDrawerContextV1 | null {
    if (!urn || !entityType || !fieldPath) return null;
    return {
        slot: 'schemaField.drawer.section',
        contractVersion: '1.0.0',
        entity: { urn, type: entityType },
        field: { fieldPath },
        ...(principal ? { principal } : {}),
    };
}

function buildHomeTileContextV1({ principal, navigate }: SlotContextBuilderArgs): HomeTileContextV1 {
    return {
        slot: 'home.tile',
        contractVersion: '1.0.0',
        navigate: navigate ?? ((path: string) => window.location.assign(path)),
        ...(principal ? { principal } : {}),
    };
}

/**
 * The context shapes this host can produce, keyed by `placement.contractVersion` then by slot.
 *
 * Adding a version is purely additive: add the new versioned type in `slotTypes`, add a builder here,
 * and register it under its version key. A released key may gain an optional field — MFEs ignore what
 * they do not recognise — but never loses one or changes what one means, so an MFE built against it
 * keeps receiving what it expects.
 */
export const SLOT_CONTEXT_BUILDERS: Record<string, Partial<Record<MFESlotId, SlotContextBuilder>>> = {
    '1.0.0': {
        'nav.page': buildNavPageContextV1,
        'entity.detail.tab': buildEntityDetailTabContextV1,
        'entity.summary.top': buildEntityRegionContextV1('entity.summary.top'),
        'entity.summary.bottom': buildEntityRegionContextV1('entity.summary.bottom'),
        'entity.sidebar.section': buildEntityRegionContextV1('entity.sidebar.section'),
        'schemaField.drawer.section': buildSchemaFieldDrawerContextV1,
        'home.tile': buildHomeTileContextV1,
    },
};

/**
 * Gate 2 — resolves the builder for an entry's declared slot + contract version.
 *
 * Returns `null` (and logs) when the entry declares a version this host has no builder for, which is
 * the fail-closed posture: the caller must not render the MFE rather than hand it a context shape it
 * was not built for. Gate 1 (`validatePlacement`) already guarantees `contractVersion` is present and
 * non-empty by the time we get here.
 */
export function getSlotContextBuilder(config: MFEConfig): SlotContextBuilder | null {
    const { slot, contractVersion } = getPlacement(config);
    const builder = SLOT_CONTEXT_BUILDERS[contractVersion]?.[slot];
    if (!builder) {
        console.error(
            `[MFE Slot] ${config.id}: no context builder for slot "${slot}" at placement.contractVersion ` +
                `"${contractVersion}"; not rendering it. Known versions: ${Object.keys(SLOT_CONTEXT_BUILDERS).join(
                    ', ',
                )}`,
        );
        return null;
    }
    return builder;
}

/** Whether this host can build a context for the entry — used to drop unsupported entries early. */
export function isSlotContractSupported(config: MFEConfig): boolean {
    return getSlotContextBuilder(config) !== null;
}

/** Builds the typed context for an entry, or `null` when its contract version is unsupported or required inputs are missing. */
export function buildSlotContext(config: MFEConfig, args: SlotContextBuilderArgs = {}): SlotContext | null {
    const builder = getSlotContextBuilder(config);
    return builder ? builder(args) : null;
}
