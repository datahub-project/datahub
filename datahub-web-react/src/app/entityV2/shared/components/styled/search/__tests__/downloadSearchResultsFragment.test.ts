import { InMemoryCache } from '@apollo/client';

import { transformResultsToCsvRow } from '@app/entityV2/shared/components/styled/search/downloadAsCsvUtil';
import possibleTypesResult from '@src/possibleTypes.generated';
import { getTestEntityRegistry } from '@utils/test-utils/TestPageContainer';

import { DownloadSearchResultsFragmentDoc } from '@graphql/scroll.generated';
import { Entity, EntityType } from '@types';

// Guards the Download as CSV fragment against drift from downloadAsCsvUtil.ts. The util reads
// schema types where every field is optional, so a column whose field the fragment does not
// select type-checks and silently writes empty cells. Adding a column: populate it on this
// dataset, and the test fails until downloadSearchResults selects the field.
const dataset = {
    __typename: 'Dataset',
    urn: 'urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)',
    type: EntityType.Dataset,
    name: 'my_table',
    platform: {
        __typename: 'DataPlatform',
        urn: 'urn:li:dataPlatform:hive',
        type: EntityType.DataPlatform,
        name: 'hive',
        properties: { __typename: 'DataPlatformProperties', displayName: 'Hive' },
    },
    properties: { __typename: 'DatasetProperties', name: 'my_table', description: 'A table' },
    ownership: {
        __typename: 'Ownership',
        owners: [
            {
                __typename: 'Owner',
                owner: {
                    __typename: 'CorpUser',
                    urn: 'urn:li:corpuser:user_a',
                    type: EntityType.CorpUser,
                    properties: { __typename: 'CorpUserProperties', fullName: 'User A', email: 'a@example.com' },
                },
            },
            {
                __typename: 'Owner',
                owner: {
                    __typename: 'CorpGroup',
                    urn: 'urn:li:corpGroup:group_a',
                    type: EntityType.CorpGroup,
                    name: 'Group A',
                    properties: { __typename: 'CorpGroupProperties', email: 'group-a@example.com' },
                },
            },
        ],
    },
    globalTags: {
        __typename: 'GlobalTags',
        tags: [{ __typename: 'TagAssociation', tag: { __typename: 'Tag', urn: 'urn:li:tag:t', name: 'tag_a' } }],
    },
    glossaryTerms: {
        __typename: 'GlossaryTerms',
        terms: [
            {
                __typename: 'GlossaryTermAssociation',
                term: { __typename: 'GlossaryTerm', urn: 'urn:li:glossaryTerm:g', name: 'term_a' },
            },
        ],
    },
    domain: {
        __typename: 'DomainAssociation',
        domain: {
            __typename: 'Domain',
            urn: 'urn:li:domain:d',
            type: EntityType.Domain,
            properties: { __typename: 'DomainProperties', name: 'Domain A' },
        },
    },
    container: {
        __typename: 'Container',
        urn: 'urn:li:container:c',
        type: EntityType.Container,
        properties: { __typename: 'ContainerProperties', name: 'Container A' },
    },
};

/** Returns only the fields of `entity` that the download fragment selects, as the server would. */
function selectDownloadFields(entity: typeof dataset): Entity {
    const cache = new InMemoryCache({ possibleTypes: possibleTypesResult.possibleTypes });
    const options = {
        id: 'download',
        fragment: DownloadSearchResultsFragmentDoc,
        fragmentName: 'downloadSearchResults',
    };
    cache.writeFragment({ ...options, data: entity });
    return cache.readFragment({ ...options, returnPartialData: true }) as Entity;
}

describe('downloadSearchResults fragment', () => {
    it('selects every field the CSV writes', () => {
        const registry = getTestEntityRegistry();
        const [fullRow] = transformResultsToCsvRow([{ entity: dataset as Entity, matchedFields: [] }], registry);
        const [downloadedRow] = transformResultsToCsvRow(
            [{ entity: selectDownloadFields(dataset), matchedFields: [] }],
            registry,
        );

        // Every column must have a value here, or the comparison below proves nothing for it.
        expect(fullRow.filter((cell) => !cell)).toEqual([]);
        expect(downloadedRow).toEqual(fullRow);
    });
});
