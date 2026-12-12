import { ESLint, Linter } from 'eslint';
import { builtinRules } from 'eslint/use-at-your-own-risk';
import path from 'path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import tsPlugin from '@typescript-eslint/eslint-plugin';
import tsParser from '@typescript-eslint/parser';

import eslintrc from '../../.eslintrc.js';
// The custom rules are CommonJS modules (loaded by ESLint via eslint-plugin-rulesdir).
import noAntdImports from '../no-antd-imports.js';
import noPhosphorGenericImports from '../no-phosphor-generic-imports.js';

// Guards .eslintrc.js against overrides that set a rule the base config also sets: ESLint
// replaces (does not merge) the rule's options, which silently drops the base bans.
//
// Each probe file path below falls inside a different set of overrides. The config for it is
// resolved by ESLint exactly as `eslint .` would, then the import-ban rules from that config
// are run on a one-line import. Only these rules are run because the full config needs type
// information, which requires the probe file to exist in the tsconfig program.

const RULE_IMPLEMENTATIONS: Record<string, unknown> = {
    'no-restricted-imports': builtinRules.get('no-restricted-imports'),
    '@typescript-eslint/no-restricted-imports': tsPlugin.rules['no-restricted-imports'],
    'rulesdir/no-phosphor-generic-imports': noPhosphorGenericImports,
    'rulesdir/no-antd-imports': noAntdImports,
};

const WEB_REACT_ROOT = path.resolve(__dirname, '../..');

const AREAS = {
    appColorEnforced: 'src/app/sharedV2/eslintProbe/Probe.tsx',
    appNoCycleOff: 'src/app/entityV2/eslintProbe/Probe.tsx',
    legacySearch: 'src/app/search/eslintProbe/Probe.tsx',
    legacyIngest: 'src/app/ingest/eslintProbe/Probe.tsx',
    dataviz: 'src/app/dataviz/eslintProbe/Probe.tsx',
    confTheme: 'src/conf/theme/eslintProbe.ts',
    test: 'src/app/sharedV2/__tests__/Probe.test.tsx',
    story: 'src/app/sharedV2/Probe.stories.tsx',
    graphql: 'src/graphql/eslintProbe.ts',
    alchemy: 'src/alchemy-components/components/EslintProbe/Probe.tsx',
    alchemyTheme: 'src/alchemy-components/theme/foundations/eslintProbe.ts',
    dayjsWrapper: 'src/utils/dayjs.ts',
    eslintRules: 'eslint-rules/__tests__/probe.test.ts',
} as const;

type Area = keyof typeof AREAS;
const ALL_AREAS = Object.keys(AREAS) as Area[];
const SRC_AREAS = ALL_AREAS.filter((area) => area !== 'eslintRules');
const except = (areas: Area[], excluded: Area[]) => areas.filter((area) => !excluded.includes(area));

const COLOR_AREAS: Area[] = ['appColorEnforced', 'appNoCycleOff', 'graphql', 'alchemy', 'dayjsWrapper'];
const ALCHEMY_AREAS: Area[] = ['alchemy', 'alchemyTheme'];

const BANS: { name: string; code: string; rule: string; bannedIn: Area[] }[] = [
    {
        name: 'moment',
        code: "import moment from 'moment';",
        rule: 'no-restricted-imports',
        bannedIn: ALL_AREAS,
    },
    {
        name: 'moment-timezone',
        code: "import moment from 'moment-timezone';",
        rule: 'no-restricted-imports',
        bannedIn: ALL_AREAS,
    },
    {
        name: 'moment/moment',
        code: "import moment from 'moment/moment';",
        rule: 'no-restricted-imports',
        bannedIn: ALL_AREAS,
    },
    {
        name: 'bare dayjs',
        code: "import dayjs from 'dayjs';",
        rule: 'no-restricted-imports',
        bannedIn: except(ALL_AREAS, ['dayjsWrapper']),
    },
    {
        name: 'lodash root',
        code: "import { debounce } from 'lodash';",
        rule: '@typescript-eslint/no-restricted-imports',
        bannedIn: ALL_AREAS,
    },
    {
        name: 'Monaco loader',
        code: "import { loader } from '@monaco-editor/react';",
        rule: '@typescript-eslint/no-restricted-imports',
        bannedIn: ALL_AREAS,
    },
    {
        name: 'Phosphor root',
        code: "import { Icon } from '@phosphor-icons/react';",
        rule: 'rulesdir/no-phosphor-generic-imports',
        bannedIn: ALL_AREAS,
    },
    {
        name: 'new antd import',
        code: "import { Button } from 'antd';",
        rule: 'rulesdir/no-antd-imports',
        bannedIn: except(SRC_AREAS, ['test', 'story', 'graphql', ...ALCHEMY_AREAS]),
    },
    {
        name: 'alchemy colors',
        code: "import { colors } from '@components';",
        rule: 'no-restricted-imports',
        bannedIn: COLOR_AREAS,
    },
    {
        name: 'raw color palette',
        code: "import { colors } from '@components/theme/foundations/colors';",
        rule: 'no-restricted-imports',
        bannedIn: COLOR_AREAS,
    },
    {
        name: 'app code in alchemy',
        code: "import { useEntityData } from '@app/entity/shared/EntityContext';",
        rule: '@typescript-eslint/no-restricted-imports',
        bannedIn: ALCHEMY_AREAS,
    },
];

const eslint = new ESLint({ cwd: WEB_REACT_ROOT });
const linter = new Linter();
linter.defineParser('ts', tsParser as never);
Object.entries(RULE_IMPLEMENTATIONS).forEach(([name, rule]) => linter.defineRule(name, rule as never));

const resolvedRules = new Map<Area, Linter.RulesRecord>();

async function ruleIdsFor(area: Area, code: string): Promise<string[]> {
    const filename = path.join(WEB_REACT_ROOT, AREAS[area]);
    let rules = resolvedRules.get(area);
    if (!rules) {
        const config = await eslint.calculateConfigForFile(filename);
        rules = Object.fromEntries(
            Object.keys(RULE_IMPLEMENTATIONS)
                .filter((name) => config.rules?.[name] !== undefined)
                .map((name) => [name, config.rules[name]]),
        ) as Linter.RulesRecord;
        resolvedRules.set(area, rules);
    }
    const messages = linter.verify(
        code,
        {
            parser: 'ts',
            parserOptions: { ecmaVersion: 2020, sourceType: 'module', ecmaFeatures: { jsx: true } },
            rules,
        },
        { filename },
    );
    const fatal = messages.find((m) => m.fatal);
    if (fatal) throw new Error(fatal.message);
    return messages.map((m) => m.ruleId ?? '');
}

const CASES = BANS.flatMap((ban) =>
    ALL_AREAS.map((area) => ({
        ban: ban.name,
        area,
        code: ban.code,
        rule: ban.rule,
        banned: ban.bannedIn.includes(area),
    })),
);

describe('.eslintrc.js import bans hold in every override area', () => {
    const previousBaselineRef = process.env.ANTD_IMPORT_BASELINE_REF;

    beforeAll(() => {
        // no-antd-imports grandfathers files that import antd on the baseline ref and fails open when
        // the ref is missing (e.g. no origin/HEAD in CI). HEAD always exists, and the probe files never
        // import antd there, so a new antd import must error.
        process.env.ANTD_IMPORT_BASELINE_REF = 'HEAD';
    });

    afterAll(() => {
        if (previousBaselineRef === undefined) delete process.env.ANTD_IMPORT_BASELINE_REF;
        else process.env.ANTD_IMPORT_BASELINE_REF = previousBaselineRef;
    });

    it.each(CASES.filter((c) => c.banned))('$ban is banned in $area', async ({ area, code, rule }) => {
        expect(await ruleIdsFor(area, code)).toContain(rule);
    });

    // Pins the current exclusion lists too: widening an exclusion on purpose means updating bannedIn.
    it.each(CASES.filter((c) => !c.banned))('$ban is allowed in $area', async ({ area, code, rule }) => {
        expect(await ruleIdsFor(area, code)).not.toContain(rule);
    });
});

// The probe paths above can miss a future override, so also check every override that sets an
// import-restriction rule keeps all of the base config's entries for that rule.
describe('.eslintrc.js overrides extend the base import restrictions', () => {
    type RestrictionEntry = { name?: string; group?: string[] };
    type RestrictionOptions = { paths?: RestrictionEntry[]; patterns?: RestrictionEntry[] };
    type RuleEntry = [string, RestrictionOptions?];
    type Override = { files: string[]; rules?: Record<string, RuleEntry> };
    const config = eslintrc as unknown as { rules: Record<string, RuleEntry>; overrides: Override[] };

    // The wrapper registers the dayjs plugins, so it is the one file allowed to import bare dayjs.
    const ALLOWED_DROPS: Record<string, string[]> = { 'src/utils/dayjs.ts': ['dayjs'] };

    // Whole entries are compared, so a kept name with changed importNames or allowTypeImports fails too.
    const entries = (options: RestrictionOptions = {}) => [...(options.paths ?? []), ...(options.patterns ?? [])];

    const cases = ['no-restricted-imports', '@typescript-eslint/no-restricted-imports'].flatMap((rule) =>
        config.overrides
            .filter((override) => override.rules?.[rule] !== undefined)
            .map((override) => ({ rule, files: override.files.join(', '), override })),
    );

    it('finds the overrides that set import restrictions', () => {
        expect(cases.length).toBeGreaterThan(0);
    });

    it.each(cases)('$rule override for $files keeps the base entries', ({ rule, override }) => {
        const base = config.rules[rule];
        const entry = override.rules?.[rule] as RuleEntry;
        const allowedDrops = override.files.flatMap((file) => ALLOWED_DROPS[file] ?? []);
        expect(entry[0]).toBe('error');
        expect(entries(entry[1])).toEqual(
            expect.arrayContaining(entries(base[1]).filter((e) => !e.name || !allowedDrops.includes(e.name))),
        );
    });
});
