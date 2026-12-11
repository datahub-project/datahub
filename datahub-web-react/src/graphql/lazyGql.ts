// Import from the `graphql` entry only. Deep paths such as `graphql/language/printer` become extra
// Vite pre-bundle entries, and esbuild then splits graphql into lazily initialized chunks that
// Apollo reads before `Kind` is set, which blanks the dev-mode app.
import { Location, Source, print } from 'graphql';
import type { DefinitionNode, DocumentNode, FragmentDefinitionNode, Token } from 'graphql';
import parseGql from 'graphql-tag';

const isDevelopment = process.env.NODE_ENV !== 'production';

function isDocument(value: unknown): value is DocumentNode {
    return !!value && (value as DocumentNode).kind === 'Document';
}

/**
 * Codegen emits every document as its own text followed only by `${SomeFragmentDoc}`
 * interpolations. Anything else (string placeholders, text between placeholders) goes
 * through graphql-tag unchanged.
 */
function isCodegenShape(strings: ReadonlyArray<string>, placeholders: unknown[]): boolean {
    return placeholders.every(isDocument) && strings.slice(1).every((s) => s.trim() === '');
}

function deepFreeze<T>(value: T): T {
    if (value && typeof value === 'object' && !Object.isFrozen(value)) {
        Object.freeze(value);
        Object.values(value).forEach(deepFreeze);
    }
    return value;
}

/**
 * Same document graphql-tag would return for the pasted-together text: this document's own
 * definitions, then each interpolated document's definitions in order, each fragment once.
 * graphql-tag drops a repeated fragment by its normalized text after parsing it again. Here each
 * fragment document is parsed once, so a repeated fragment usually arrives as the same node and
 * is dropped by identity, at no cost. A fragment parsed separately as part of another document
 * (a multi-definition or plain graphql-tag document) arrives as a different node with the same
 * name; it is compared by printed text and dropped if identical. Two different fragments with one
 * name (graphql-tag only warns) throw outside production; production keeps both, as graphql-tag
 * does, and the server rejects the query.
 */
function compose(own: DocumentNode, nested: DocumentNode[]): DocumentNode {
    const definitions: DefinitionNode[] = [];
    const fragmentsByName = new Map<string, FragmentDefinitionNode[]>();
    const add = (definition: DefinitionNode) => {
        if (definition.kind === 'FragmentDefinition') {
            const name = definition.name.value;
            const seen = fragmentsByName.get(name);
            if (!seen) {
                fragmentsByName.set(name, [definition]);
            } else {
                if (seen.includes(definition)) return;
                const text = print(definition);
                if (seen.some((other) => print(other) === text)) return;
                if (isDevelopment) {
                    throw new Error(`lazyGql: two different GraphQL fragments are named ${name}`);
                }
                seen.push(definition);
            }
        }
        definitions.push(definition);
    };
    own.definitions.forEach(add);
    nested.forEach((doc) => doc.definitions.forEach(add));
    return { kind: 'Document', definitions };
}

/**
 * Drop-in `gql` that defers parsing until the DocumentNode is first read. Codegen emits
 * hundreds of documents into the signed-in shell; parsing them during module evaluation
 * dominates the pre-paint long task (CAT-3693). Apollo only needs the AST when a hook runs,
 * which is after first paint for almost all of those documents.
 *
 * Each document parses only its own text and reuses the already-parsed definitions of the
 * fragment documents interpolated into it. graphql-tag would paste every nested
 * fragment's full text into each query and parse it again, so a search query re-parsed the
 * same few dozen fragments hundreds of times. The shared AST nodes are frozen outside
 * production builds, so any code that mutates them fails in tests and development.
 *
 * Returns a plain object with lazy getters rather than a Proxy, so freezing, structured
 * cloning, spreading and JSON serialization behave as they do for a normal DocumentNode.
 * `kind` is constant, so graphql-tag's fragment interpolation check (`arg.kind === 'Document'`)
 * does not force a parse. `loc` covers the same pasted-together text as graphql-tag's, so a
 * graphql-tag `gql` that interpolates one of these documents still gets every fragment; reading
 * it concatenates strings and does not parse.
 */
export function gql(literals: ReadonlyArray<string> | Readonly<string>, ...placeholders: unknown[]): DocumentNode {
    const strings: ReadonlyArray<string> = typeof literals === 'string' ? [literals] : (literals as string[]);
    const fastPath = isCodegenShape(strings, placeholders);

    let parsed: DocumentNode | undefined;
    const parse = (): DocumentNode => {
        if (!parsed) {
            if (!fastPath) {
                parsed = parseGql(literals, ...placeholders);
            } else if (placeholders.length === 0) {
                parsed = parseGql(strings[0]);
            } else {
                parsed = compose(parseGql(strings[0]), placeholders as DocumentNode[]);
            }
            if (isDevelopment) {
                deepFreeze(parsed);
            }
        }
        return parsed;
    };

    let loc: Location | undefined;
    const getLoc = (): Location | undefined => {
        if (!fastPath) {
            return parse().loc;
        }
        if (!loc) {
            const body = strings.reduce(
                (text, literal, i) => text + (placeholders[i - 1] as DocumentNode).loc?.source.body + literal,
            );
            // Same shape graphql-tag leaves on a document's root: start, end and source, no tokens.
            const rootLoc: { -readonly [K in keyof Location]?: Location[K] } = new Location(
                { start: 0 } as Token,
                { end: body.length } as Token,
                new Source(body),
            );
            delete rootLoc.startToken;
            delete rootLoc.endToken;
            loc = rootLoc as Location;
        }
        return loc;
    };

    return Object.defineProperties(
        {},
        {
            kind: { value: 'Document', enumerable: true },
            definitions: { get: () => parse().definitions, enumerable: true },
            loc: { get: getLoc, enumerable: true },
        },
    ) as DocumentNode;
}

export default gql;
