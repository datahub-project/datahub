/**
 * Typed slot contract between the DataHub host and a micro frontend (MFE).
 *
 * A *slot* is a named, host-owned region an MFE can be placed into via the `placement` field of its
 * `microFrontends[]` YAML entry. The host builds a typed context for the slot at render time and hands
 * it to the MFE's `mount(el, ctx)` entry point. MFE authors should `import type` from this file so both
 * sides of the boundary share one definition.
 *
 * Versioning: an entry declares the shape it was built against via `placement.contractVersion`, and the
 * host stamps that version back into the context it hands over. MFEs must ignore fields they do not
 * recognise, so a new OPTIONAL field can be added to a shipped version without a new version — mark it
 * optional and note which release began sending it, since older hosts will omit it. Add a NEW versioned
 * type here plus a builder in `slotContextBuilders` only when a change can break a reader (removing or
 * renaming a field, changing its type or its meaning) or when an MFE must be able to *require* something
 * newly added. Never widen `SlotBaseContext` with surface-specific fields.
 */

/**
 * Slots the host currently exposes. `nav.page` is the original full-page MFE surface; `entity.detail.tab`
 * adds a tab to an entity page; the `entity.summary.*` slots are inline regions at the top and bottom of an
 * entity's Summary tab; `entity.sidebar.section` is a section of the entity's right-hand sidebar;
 * `schemaField.drawer.section` is a section of the column drawer; `home.tile` is a module-styled tile above
 * the home page modules.
 */
export type MFESlotId =
    | 'nav.page'
    | 'entity.detail.tab'
    | 'entity.summary.top'
    | 'entity.summary.bottom'
    | 'entity.sidebar.section'
    | 'schemaField.drawer.section'
    | 'home.tile';

export const MFE_SLOT_IDS: readonly MFESlotId[] = [
    'nav.page',
    'entity.detail.tab',
    'entity.summary.top',
    'entity.summary.bottom',
    'entity.sidebar.section',
    'schemaField.drawer.section',
    'home.tile',
];

/** Inline regions on an entity page: the Summary tab's top and bottom, and sidebar sections. */
export type EntityRegionSlotId = 'entity.summary.top' | 'entity.summary.bottom' | 'entity.sidebar.section';

export const DEFAULT_MFE_SLOT: MFESlotId = 'nav.page';

/** The contract version assumed for entries that predate `placement` (legacy nav-only YAML). */
export const DEFAULT_SLOT_CONTRACT_VERSION = '1.0.0';

/** Fields every slot context carries, regardless of surface. */
export type SlotBaseContext = {
    slot: MFESlotId;
    /** Host-stamped at render time; mirrors the entry's `placement.contractVersion`. */
    contractVersion: string;
    /** The authenticated user, when known. MFEs can also call GraphQL directly with the session. */
    principal?: { user: string };
};

/** Context for a full-page MFE reached from the left navigation (`/mfe<path>`) — v1. */
export type NavPageContextV1 = SlotBaseContext & {
    slot: 'nav.page';
    contractVersion: '1.0.0';
};

/** Context for an MFE rendered as a tab on an entity profile page — v1. */
export type EntityDetailTabContextV1 = SlotBaseContext & {
    slot: 'entity.detail.tab';
    contractVersion: '1.0.0';
    entity: {
        urn: string;
        /** GraphQL `EntityType` name, e.g. `DATASET`. */
        type: string;
    };
};

/**
 * Context for an MFE rendered inline on an entity page (Summary tab regions, sidebar sections) — v1. Same
 * entity identity as a tab; `slot` tells a remote placed in several regions which one it is rendering.
 */
export type EntityRegionContextV1 = SlotBaseContext & {
    slot: EntityRegionSlotId;
    contractVersion: '1.0.0';
    entity: {
        urn: string;
        /** GraphQL `EntityType` name, e.g. `DATASET`. */
        type: string;
    };
};

/**
 * Context for an MFE rendered as a section of the column drawer's About panel (on a dataset's Columns tab) — v1.
 * `entity` is the dataset; `field` is the column the drawer is showing.
 */
export type SchemaFieldDrawerContextV1 = SlotBaseContext & {
    slot: 'schemaField.drawer.section';
    contractVersion: '1.0.0';
    entity: { urn: string; type: string };
    field: { fieldPath: string };
};

/**
 * Context for an MFE rendered as a tile on the standard home page, above the modules — v1. The tile spans
 * the width of two modules and its height follows its content.
 */
export type HomeTileContextV1 = SlotBaseContext & {
    slot: 'home.tile';
    contractVersion: '1.0.0';
    /** Navigates inside DataHub without a page reload, e.g. `navigate('/search?query=orders')`. */
    navigate: (path: string) => void;
};

/**
 * Every versioned context the host can emit for a slot. Widen these unions as new versions ship
 * (e.g. `NavPageContextV1 | NavPageContextV2`). Adding an optional field to a shipped version is fine;
 * removing one, or changing its type or meaning, needs a new version.
 */
export type NavPageContext = NavPageContextV1;
export type EntityDetailTabContext = EntityDetailTabContextV1;
export type EntityRegionContext = EntityRegionContextV1;
export type SchemaFieldDrawerContext = SchemaFieldDrawerContextV1;
export type HomeTileContext = HomeTileContextV1;

export type SlotContextMap = {
    'nav.page': NavPageContext;
    'entity.detail.tab': EntityDetailTabContext;
    'entity.summary.top': EntityRegionContext;
    'entity.summary.bottom': EntityRegionContext;
    'entity.sidebar.section': EntityRegionContext;
    'schemaField.drawer.section': SchemaFieldDrawerContext;
    'home.tile': HomeTileContext;
};

export type SlotContext = SlotContextMap[MFESlotId];

/** Signature of the `mount` function an MFE exposes for a given slot. */
export type MFEMountFn<S extends MFESlotId = MFESlotId> = (
    el: HTMLElement,
    ctx: SlotContextMap[S],
) => (() => void) | void;

export function isMFESlotId(value: unknown): value is MFESlotId {
    return typeof value === 'string' && (MFE_SLOT_IDS as readonly string[]).includes(value);
}
