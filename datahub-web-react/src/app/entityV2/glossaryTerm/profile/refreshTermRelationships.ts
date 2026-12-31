import { ApolloClient } from '@apollo/client';

import { GetTermRelationshipPagesDocument } from '@graphql/glossary.generated';

// DataHub Core writes a relationship without waiting for the graph index, which the views read
// relationships from and which lags the write.
export const GRAPH_INDEX_DELAY_MS = 2000;

/**
 * Reloads every view of term relationships, once the graph index has a write.
 * `urn` is the entity whose page made the change and `otherTermUrns` the terms on the other end of
 * it: what is kept of those is dropped, so they are read again when next opened.
 */
export default async function refreshTermRelationships(
    client: ApolloClient<unknown>,
    _urn: string,
    otherTermUrns: string[],
): Promise<void> {
    await new Promise((resolve) => {
        window.setTimeout(resolve, GRAPH_INDEX_DELAY_MS);
    });
    otherTermUrns.forEach((otherUrn) =>
        client.cache.evict({ id: 'ROOT_QUERY', fieldName: 'glossaryTerm', args: { urn: otherUrn } }),
    );
    await client.refetchQueries({ include: [GetTermRelationshipPagesDocument] });
}
