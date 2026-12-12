import { Container, Entity, EntityType } from '@types';

interface OptionWithEntity {
    value: string;
    entity?: Entity | null;
}

type GetLabel = (entity: Entity) => string;

const getParentChain = (entity: Entity): Entity[] => (entity as Container).parentContainers?.containers || [];

const toKey = (label: string): string => label.trim().toLowerCase();

// Roughly what fits in the option row next to the checkbox and count.
export const MAX_PATH_CHARS = 32;
export const MAX_SEGMENT_CHARS = 14;

const ELLIPSIS = '\u2026';

// Cut from the middle: same-named containers usually differ at the start or the end of a name
// ("..._2019_to_2024" vs "..._2014_to_2018"), so both ends stay visible.
const shortenName = (name: string): string => {
    if (name.length <= MAX_SEGMENT_CHARS) return name;
    const head = Math.floor((MAX_SEGMENT_CHARS - 1) / 2);
    const tail = Math.ceil((MAX_SEGMENT_CHARS - 1) / 2);
    return `${name.slice(0, head)}${ELLIPSIS}${name.slice(name.length - tail)}`;
};

/**
 * A parent shown to tell same-named options apart. `shared`: every option in the group has this name at
 * this level. `keepWhole`: shortening names at this level would make different names look the same.
 */
export interface DisambiguatingParent {
    entity: Entity;
    shared: boolean;
    keepWhole: boolean;
}

/**
 * Container filter options often share a name: a "store" schema can exist in several databases, so
 * the option list would show several identical "store" entries. For each group of container options
 * whose labels collide, find the fewest parent levels (nearest parent first, so the database before
 * any higher level) that make the group's labels unique, and return those parents per option value.
 * Options with a unique label are left out, so the list only grows where it has to. If no depth tells
 * a group apart (the same names all the way up), every option in it gets its whole parent chain.
 *
 * Parents are returned nearest-first, the order `parentContainers` uses. Each is marked `shared` when
 * the whole group has the same name at that level, since such a level tells nothing apart and can be
 * collapsed when the path is too long to show whole, and `keepWhole` when shortening the level's names
 * would make different names look the same.
 */
export function getContainerDisambiguationParents(
    options: OptionWithEntity[],
    getLabel: GetLabel,
): Map<string, DisambiguatingParent[]> {
    const groups = new Map<string, OptionWithEntity[]>();
    options.forEach((option) => {
        if (option.entity?.type !== EntityType.Container) return;
        const key = toKey(getLabel(option.entity));
        groups.set(key, [...(groups.get(key) || []), option]);
    });

    const result = new Map<string, DisambiguatingParent[]>();
    groups.forEach((group) => {
        if (group.length < 2) return;
        const chains = group.map((option) => getParentChain(option.entity as Entity));
        const maxDepth = Math.max(...chains.map((chain) => chain.length));
        const pathKey = (chain: Entity[], depth: number) =>
            chain
                .slice(0, depth)
                .map((parent) => toKey(getLabel(parent)))
                .join('/');

        let depth = maxDepth;
        for (let candidate = 1; candidate < maxDepth; candidate++) {
            const keys = new Set(chains.map((chain) => pathKey(chain, candidate)));
            if (keys.size === chains.length) {
                depth = candidate;
                break;
            }
        }

        // A chain shorter than `level` has no name there, which counts as different from every name.
        const levelNames = (level: number): (string | null)[] =>
            chains.map((chain) => (chain[level] ? getLabel(chain[level]) : null));
        const levels = Array.from({ length: depth }, (_, level) => {
            const names = levelNames(level);
            const distinct = new Set(names.map((name) => name && toKey(name)));
            const distinctShortened = new Set(names.map((name) => name && toKey(shortenName(name))));
            return {
                shared: distinct.size === 1 && !distinct.has(null),
                keepWhole: distinctShortened.size < distinct.size,
            };
        });

        group.forEach((option, index) => {
            const parents = chains[index].slice(0, depth).map((entity, level) => ({ entity, ...levels[level] }));
            if (parents.length) result.set(option.value, parents);
        });
    });
    return result;
}

/** A dotted path from the outermost of `parents` (nearest-first) down to `label`: "petshop_east.store". */
export function formatContainerPath(label: string, parents: Entity[], getLabel: GetLabel): string {
    return [...parents].reverse().map(getLabel).concat(label).join('.');
}

/** The container's full path, from its outermost parent container down to the container itself. */
export function getFullContainerPath(entity: Entity, getLabel: GetLabel): string {
    return formatContainerPath(getLabel(entity), getParentChain(entity), getLabel);
}

/** One piece of a displayed path. `hidden` is the text an ellipsis in `text` stands for, if any. */
export interface ContainerPathSegment {
    key: string;
    text: string;
    hidden?: string;
}

const shorten = (key: string, name: string, keepWhole = false): ContainerPathSegment => {
    const text = keepWhole ? name : shortenName(name);
    return text === name ? { key, text } : { key, text, hidden: name };
};

/**
 * The path to display for `label` with its disambiguating `parents` (nearest-first). Short paths are
 * shown whole. In a long one, each run of levels the whole group shares collapses to one ellipsis (those
 * levels tell nothing apart), the levels that differ stay, and over-long names are shortened in the
 * middle unless that would make them look alike. Each ellipsis records what it hides.
 */
export function getContainerPathSegments(
    label: string,
    parents: DisambiguatingParent[],
    getLabel: GetLabel,
): ContainerPathSegment[] {
    const outerFirst = [...parents].reverse();
    const names = outerFirst.map((parent) => getLabel(parent.entity));
    if (names.concat(label).join('.').length <= MAX_PATH_CHARS) {
        return outerFirst
            .map((parent, index) => ({ key: parent.entity.urn, text: names[index] }))
            .concat({ key: 'self', text: label });
    }

    const segments: ContainerPathSegment[] = [];
    let sharedRun: string[] = [];
    let sharedRunKey = '';
    const closeSharedRun = () => {
        if (sharedRun.length) segments.push({ key: sharedRunKey, text: ELLIPSIS, hidden: sharedRun.join('.') });
        sharedRun = [];
    };
    outerFirst.forEach((parent, index) => {
        if (parent.shared) {
            if (!sharedRun.length) sharedRunKey = `collapsed:${parent.entity.urn}`;
            sharedRun.push(names[index]);
        } else {
            closeSharedRun();
            segments.push(shorten(parent.entity.urn, names[index], parent.keepWhole));
        }
    });
    closeSharedRun();
    return segments.concat(shorten('self', label));
}
