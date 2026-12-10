import { ApolloClient, ApolloLink, InMemoryCache, Observable } from '@apollo/client';
import { DocumentNode, FragmentDefinitionNode, OperationDefinitionNode, print } from 'graphql';
import parseGqlTag from 'graphql-tag';
import { Mock, describe, expect, it, vi } from 'vitest';

import { gql } from '@graphql/lazyGql';

vi.mock('graphql-tag', async () => {
    const actual = await vi.importActual<typeof import('graphql-tag')>('graphql-tag');
    return {
        ...actual,
        default: vi.fn(actual.default),
    };
});

type GeneratedModule = Record<string, unknown>;

const generatedModules = import.meta.glob<GeneratedModule>(['/src/**/*.generated.ts']);

function isDocument(value: unknown): value is DocumentNode {
    return !!value && (value as DocumentNode).kind === 'Document';
}

async function loadGeneratedDocuments(): Promise<Map<string, DocumentNode>> {
    const documents = new Map<string, DocumentNode>();
    await Promise.all(
        Object.entries(generatedModules).map(async ([path, load]) => {
            Object.entries(await load()).forEach(([name, value]) => {
                if (isDocument(value)) documents.set(`${path}#${name}`, value);
            });
        }),
    );
    return documents;
}

const parseGql = parseGqlTag as unknown as Mock;

describe('lazyGql', () => {
    it('does not parse until the DocumentNode is read', async () => {
        parseGql.mockClear();

        const doc = gql`
            query LazyGqlProbe {
                __typename
            }
        `;

        expect(parseGql).not.toHaveBeenCalled();
        expect(doc.kind).toBe('Document');
        expect(parseGql).not.toHaveBeenCalled();
        expect(doc.definitions).toHaveLength(1);
        expect(parseGql).toHaveBeenCalledTimes(1);
        expect(doc.loc?.source.body).toContain('LazyGqlProbe');
        expect(parseGql).toHaveBeenCalledTimes(1);
    });

    it('interpolates lazy fragment documents the way codegen emits them', async () => {
        const fragment = gql`
            fragment LazyGqlFragment on Query {
                __typename
            }
        `;
        const query = gql`
            query LazyGqlWithFragment {
                ...LazyGqlFragment
            }
            ${fragment}
        `;

        expect(query.definitions.map((definition) => definition.kind)).toEqual([
            'OperationDefinition',
            'FragmentDefinition',
        ]);
    });

    it('parses each fragment once and reuses its definition in every document that includes it', async () => {
        const leaf = gql`
            fragment ReuseLeaf on Query {
                __typename
            }
        `;
        const left = gql`
            fragment ReuseLeft on Query {
                ...ReuseLeaf
            }
            ${leaf}
        `;
        const right = gql`
            fragment ReuseRight on Query {
                ...ReuseLeaf
            }
            ${leaf}
        `;
        const query = gql`
            query ReuseQuery {
                ...ReuseLeft
                ...ReuseRight
            }
            ${left}
            ${right}
        `;
        parseGql.mockClear();

        const names = query.definitions.map((d) => (d as FragmentDefinitionNode | OperationDefinitionNode).name?.value);
        expect(names).toEqual(['ReuseQuery', 'ReuseLeft', 'ReuseLeaf', 'ReuseRight']);

        // Every parse got one document's own text: no fragment text was pasted in and parsed again.
        const parsedTexts = parseGql.mock.calls.map(([text]) => String(text));
        expect(parsedTexts).toHaveLength(4);
        expect(parsedTexts.filter((text) => text.includes('fragment ReuseLeaf'))).toHaveLength(1);
        expect(parsedTexts.every((text) => (text.match(/(fragment|query) Reuse/g) ?? []).length === 1)).toBe(true);

        const leafDefinition = leaf.definitions[0];
        expect(query.definitions[2]).toBe(leafDefinition);
        expect(left.definitions[1]).toBe(leafDefinition);
        expect(right.definitions[1]).toBe(leafDefinition);
    });

    it('rejects two different fragments with the same name outside production', async () => {
        const first = gql`
            fragment SameNameFragment on Query {
                __typename
            }
        `;
        const second = gql`
            fragment SameNameFragment on Query {
                __schema {
                    description
                }
            }
        `;
        const query = gql`
            query SameNameQuery {
                ...SameNameFragment
            }
            ${first}
            ${second}
        `;

        expect(() => query.definitions).toThrow(/SameNameFragment/);
    });

    it('keeps one copy of a fragment that is also parsed inside another document, in development and production', async () => {
        const graphqlTag = (await vi.importActual<typeof import('graphql-tag')>('graphql-tag'))
            .default as unknown as typeof gql;
        const leafText = 'fragment RepeatLeaf on Query { __typename }';
        const multiText = `query RepeatMulti { ...RepeatMiddle ...RepeatLeaf } ${leafText} `;
        const plainQueryText = 'query RepeatPlain { ...RepeatMiddle ...RepeatOther } ';
        // Pairs of [lazyGql document, graphql-tag document] built from the same template.
        const cases = (lazy: typeof gql): [string, DocumentNode, DocumentNode][] => {
            const leaf = lazy([leafText]);
            const middle = lazy(['fragment RepeatMiddle on Query { ...RepeatLeaf } ', ''], leaf);
            // A plain graphql-tag document that carries the same fragment next to another definition.
            const plain = graphqlTag([`fragment RepeatOther on Query { __typename } ${leafText}`]);
            return [
                ['multi-definition document', lazy([multiText, ''], middle), graphqlTag([multiText, ''], middle)],
                [
                    'plain graphql-tag document',
                    lazy([plainQueryText, ' ', ''], middle, plain),
                    graphqlTag([plainQueryText, ' ', ''], middle, plain),
                ],
            ];
        };
        // One labelled row per case, so a failure names the mode and document that broke.
        const check = (mode: string, lazy: typeof gql) => {
            const rows = cases(lazy).map(([label, doc, expected]) => {
                let actual: { error?: string; leafCopies?: number; printed?: string; definitions?: string };
                try {
                    const { definitions } = doc;
                    actual = {
                        leafCopies: definitions.filter(
                            (d) => d.kind === 'FragmentDefinition' && d.name.value === 'RepeatLeaf',
                        ).length,
                        printed: print(doc),
                        definitions: JSON.stringify(definitions),
                    };
                } catch (error) {
                    actual = { error: String(error) };
                }
                return {
                    actual: { mode, label, ...actual },
                    expected: {
                        mode,
                        label,
                        leafCopies: 1,
                        printed: print(expected),
                        definitions: JSON.stringify(expected.definitions),
                    },
                };
            });
            expect(rows.map((row) => row.actual)).toEqual(rows.map((row) => row.expected));
        };

        check('development', gql);

        vi.resetModules();
        vi.stubEnv('NODE_ENV', 'production');
        try {
            const { gql: productionGql } = await import('@graphql/lazyGql');
            check('production', productionGql);
        } finally {
            vi.unstubAllEnvs();
            vi.resetModules();
        }
    });

    it('handles a fragment name in two documents as graphql-tag does in production', async () => {
        const graphqlTag = (await vi.importActual<typeof import('graphql-tag')>('graphql-tag')).default;
        vi.resetModules();
        vi.stubEnv('NODE_ENV', 'production');
        try {
            const { gql: productionGql } = await import('@graphql/lazyGql');
            const fragmentText = (selection: string) => `fragment ProdNameFragment on Query { ${selection} }`;
            const queryText = 'query ProdNameQuery { ...ProdNameFragment }';
            const names = (d: DocumentNode) => d.definitions.map((def) => (def as FragmentDefinitionNode).name.value);
            const build = (a: string, b: string) => [
                productionGql([`${queryText} `, ' ', ''], productionGql(a), productionGql(b)),
                graphqlTag([`${queryText} `, ' ', ''], a, b) as DocumentNode,
            ];

            const [sameText, sameTextExpected] = build(fragmentText('__typename'), fragmentText('__typename'));
            expect(print(sameText)).toBe(print(sameTextExpected));
            expect(names(sameText)).toEqual(['ProdNameQuery', 'ProdNameFragment']);

            const [differentText, differentExpected] = build(fragmentText('__typename'), fragmentText('a: __typename'));
            expect(print(differentText)).toBe(print(differentExpected));
            expect(names(differentText)).toEqual(['ProdNameQuery', 'ProdNameFragment', 'ProdNameFragment']);
            expect(Object.isFrozen(differentText.definitions)).toBe(false);
        } finally {
            vi.unstubAllEnvs();
            vi.resetModules();
        }
    });

    it('freezes the shared AST so a consumer cannot mutate another document', async () => {
        const fragment = gql`
            fragment FrozenFragment on Query {
                __typename
            }
        `;
        const query = gql`
            query FrozenQuery {
                ...FrozenFragment
            }
            ${fragment}
        `;
        const shared = query.definitions[1] as FragmentDefinitionNode;

        expect(Object.isFrozen(query.definitions)).toBe(true);
        expect(Object.isFrozen(shared)).toBe(true);
        expect(Object.isFrozen(shared.selectionSet.selections[0])).toBe(true);
        expect(() => {
            (shared.selectionSet.selections as unknown[]).push({});
        }).toThrow(TypeError);
        expect(print(fragment)).toContain('__typename');
    });

    it('sends nested fragments through Apollo, which adds __typename on a copy', async () => {
        const fragment = gql`
            fragment ApolloFragment on Query {
                me {
                    corpUser {
                        urn
                    }
                }
            }
        `;
        const query = gql`
            query ApolloQuery {
                ...ApolloFragment
            }
            ${fragment}
        `;
        const sent: string[] = [];
        const client = new ApolloClient({
            cache: new InMemoryCache({ addTypename: true }),
            link: new ApolloLink((operation) => {
                sent.push(print(operation.query));
                return Observable.of({
                    data: { me: { __typename: 'AuthenticatedUser', corpUser: { __typename: 'CorpUser', urn: 'u' } } },
                });
            }),
        });

        const result = await client.query({ query });

        expect(result.data.me.corpUser.urn).toBe('u');
        expect(sent[0]).toContain('fragment ApolloFragment on Query');
        expect(sent[0]).toContain('__typename');
        expect(print(fragment)).not.toContain('__typename');
    });

    it('gives a graphql-tag gql that interpolates a lazy document every nested fragment', async () => {
        const leaf = gql`
            fragment PlainLeaf on Query {
                __typename
            }
        `;
        const middle = gql`
            fragment PlainMiddle on Query {
                ...PlainLeaf
            }
            ${leaf}
        `;
        parseGql.mockClear();

        const plain = parseGql`
            query PlainQuery {
                ...PlainMiddle
            }
            ${middle}
        ` as DocumentNode;

        expect(parseGql).toHaveBeenCalledTimes(1);
        expect(plain.definitions.map((d) => (d as FragmentDefinitionNode).name.value)).toEqual([
            'PlainQuery',
            'PlainMiddle',
            'PlainLeaf',
        ]);
    });

    it('falls back to graphql-tag for documents codegen does not emit', async () => {
        const field = '__typename';
        const doc = gql`
            query FallbackQuery {
                ${field}
            }
        `;

        expect(print(doc)).toContain('__typename');
        expect(doc.loc?.source.body).toContain('__typename');

        const fragment = gql`
            fragment FallbackFragment on Query {
                __typename
            }
        `;
        const fragmentNames = (d: DocumentNode) =>
            d.definitions.map((def) => (def as FragmentDefinitionNode).name.value);
        const stringFragment = gql`
            query FallbackStringFragment {
                ...FallbackText
            }
            ${'fragment FallbackText on Query { __typename }'}
        `;
        const textAfterFragment = gql`
            query FallbackTextAfter {
                ...FallbackFragment
                ...FallbackTrailing
            }
            ${fragment}
            fragment FallbackTrailing on Query {
                __typename
            }
        `;

        expect(fragmentNames(stringFragment)).toEqual(['FallbackStringFragment', 'FallbackText']);
        expect(fragmentNames(textAfterFragment)).toEqual(['FallbackTextAfter', 'FallbackFragment', 'FallbackTrailing']);
    });

    it('builds every generated document exactly as graphql-tag does', async () => {
        const documents = await loadGeneratedDocuments();

        vi.resetModules();
        vi.doMock('@graphql/lazyGql', async () => {
            const graphqlTag = (await vi.importActual<typeof import('graphql-tag')>('graphql-tag')).default;
            return { gql: graphqlTag, default: graphqlTag };
        });
        const reference = await loadGeneratedDocuments();
        vi.doUnmock('@graphql/lazyGql');

        expect(documents.size).toBeGreaterThan(400);
        expect([...documents.keys()].sort()).toEqual([...reference.keys()].sort());
        const mismatches = [...documents.entries()].filter(([key, doc]) => {
            const expected = reference.get(key) as DocumentNode;
            return (
                print(doc) !== print(expected) ||
                JSON.stringify(doc.definitions) !== JSON.stringify(expected.definitions) ||
                doc.loc?.source.body !== expected.loc?.source.body ||
                doc.loc?.start !== expected.loc?.start ||
                doc.loc?.end !== expected.loc?.end
            );
        });
        expect(mismatches.map(([key]) => key)).toEqual([]);
    }, 120_000);

    it('behaves like a plain DocumentNode when frozen, cloned or serialized', async () => {
        const doc = gql`
            query LazyGqlPlain {
                __typename
            }
        `;
        const expected = print(doc);

        expect(print(structuredClone(doc))).toBe(expected);
        expect(print({ ...doc })).toBe(expected);
        expect(JSON.parse(JSON.stringify(doc)).definitions).toHaveLength(1);
        expect(print(Object.freeze(doc))).toBe(expected);
    });
});
