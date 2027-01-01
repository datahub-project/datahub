import { getEntityTypeMenuOptions } from '@app/searchV2/filters/value/EntityTypeMenu.utils';

const option = (value: string) => ({ value, count: 1 });

const API = option('API');
const MCP_TOOL = option('API␞MCP_TOOL');
const REST_ENDPOINT = option('API␞REST_ENDPOINT');
const PEOPLE = option('CORP_USER');
const SERVICE_ACCOUNT = option('CORP_USER␞SERVICE_ACCOUNT');
const DATASET = option('DATASET');
const TABLE = option('DATASET␞Table');

const allOptions = [API, MCP_TOOL, REST_ENDPOINT, PEOPLE, SERVICE_ACCOUNT, DATASET, TABLE];

function search(searchQuery: string | undefined, matchingOptions = allOptions) {
    return getEntityTypeMenuOptions({
        allOptions,
        aggOptions: allOptions,
        matchingOptions,
        searchQuery,
        includeSubTypes: true,
    }).map(({ option: parent, subTypeOptions }) => ({
        parent: parent.value,
        subTypes: subTypeOptions?.map((subType) => subType.value),
    }));
}

describe('getEntityTypeMenuOptions', () => {
    it('shows every entity type with all its subtypes when not searching', () => {
        expect(search(undefined)).toEqual([
            { parent: 'API', subTypes: ['API␞MCP_TOOL', 'API␞REST_ENDPOINT'] },
            { parent: 'CORP_USER', subTypes: ['CORP_USER␞SERVICE_ACCOUNT'] },
            { parent: 'DATASET', subTypes: ['DATASET␞Table'] },
        ]);
    });

    it('keeps all subtypes of an entity type whose own name matches', () => {
        expect(search('api', [API])).toEqual([{ parent: 'API', subTypes: ['API␞MCP_TOOL', 'API␞REST_ENDPOINT'] }]);
    });

    it('shows an entity type with only the subtypes that match', () => {
        expect(search('mcp', [MCP_TOOL])).toEqual([{ parent: 'API', subTypes: ['API␞MCP_TOOL'] }]);
    });

    it('matches a subtype by its readable label', () => {
        expect(search('service account', [])).toEqual([
            { parent: 'CORP_USER', subTypes: ['CORP_USER␞SERVICE_ACCOUNT'] },
        ]);
        expect(search('table', [])).toEqual([{ parent: 'DATASET', subTypes: ['DATASET␞Table'] }]);
    });

    it('matches a subtype by the plural label the menu shows', () => {
        expect(search('tables', [])).toEqual([{ parent: 'DATASET', subTypes: ['DATASET␞Table'] }]);
        expect(search('service accounts', [])).toEqual([
            { parent: 'CORP_USER', subTypes: ['CORP_USER␞SERVICE_ACCOUNT'] },
        ]);
    });

    it('lists a subtype only under its own entity type', () => {
        const SERVICE = option('SERVICE');
        const options = [SERVICE, PEOPLE, SERVICE_ACCOUNT];
        const result = getEntityTypeMenuOptions({
            allOptions: options,
            aggOptions: options,
            matchingOptions: options,
            searchQuery: undefined,
            includeSubTypes: true,
        });
        expect(result.map(({ option: parent, subTypeOptions }) => [parent.value, subTypeOptions?.length])).toEqual([
            ['SERVICE', 0],
            ['CORP_USER', 1],
        ]);
    });

    it('hides entity types when neither they nor their subtypes match', () => {
        expect(search('chart', [])).toEqual([]);
    });
});
