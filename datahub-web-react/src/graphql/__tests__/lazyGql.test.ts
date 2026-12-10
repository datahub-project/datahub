import { ApolloClient, ApolloLink, InMemoryCache, Observable } from '@apollo/client';
import { DocumentNode, FragmentDefinitionNode, OperationDefinitionNode, print } from 'graphql';
import { describe, expect, it, vi } from 'vitest';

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

async function parseGqlMock() {
    return (await import('graphql-tag')).default as unknown as ReturnType<typeof vi.fn>;
}

describe('lazyGql', () => {
    it('does not parse until the DocumentNode is read', async () => {
        const parseGql = await parseGqlMock();
        const { gql } = await import('@graphql/lazyGql');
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
        const { gql } = await import('@graphql/lazyGql');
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
        const parseGql = await parseGqlMock();
        const { gql } = await import('@graphql/lazyGql');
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
        const { gql } = await import('@graphql/lazyGql');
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

    it('handles a fragment name in two documents as graphql-tag does in production', async () => {
        const graphqlTag = (await vi.importActual<typeof import('graphql-tag')>('graphql-tag')).default;
        vi.resetModules();
        vi.stubEnv('NODE_ENV', 'production');
        try {
            const { gql } = await import('@graphql/lazyGql');
            const fragmentText = (selection: string) => `fragment ProdNameFragment on Query { ${selection} }`;
            const queryText = 'query ProdNameQuery { ...ProdNameFragment }';
            const names = (d: DocumentNode) => d.definitions.map((def) => (def as FragmentDefinitionNode).name.value);
            const build = (a: string, b: string) => [
                gql([`${queryText} `, ' ', ''], gql(a), gql(b)),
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
        const { gql } = await import('@graphql/lazyGql');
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
        const { gql } = await import('@graphql/lazyGql');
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
        const parseGql = await parseGqlMock();
        const { gql } = await import('@graphql/lazyGql');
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
        const { gql } = await import('@graphql/lazyGql');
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
        const { gql } = await import('@graphql/lazyGql');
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
