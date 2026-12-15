import { type Page, expect } from '@playwright/test';
import { GraphQLHelper } from './graphql-helper';
import { TIMEOUTS } from '../utils/constants';

const CREATE_DATA_PRODUCT = `
  mutation createDataProduct($input: CreateDataProductInput!) {
    createDataProduct(input: $input) { urn }
  }
`;

const GET_DATA_PRODUCT = `
  query dataProduct($urn: String!) {
    dataProduct(urn: $urn) {
      urn
      properties { name parentDataProduct { urn } }
      domain { domain { urn } }
    }
  }
`;

const SEARCH_DATA_PRODUCTS = `
  query searchAcrossEntities($input: SearchAcrossEntitiesInput!) {
    searchAcrossEntities(input: $input) {
      searchResults {
        entity {
          urn
          ... on DataProduct { properties { name } }
        }
      }
    }
  }
`;

/** A Data Product as GraphQL reads it back: its Domain and parent are null when unset. */
export type DataProductSnapshot = {
  urn: string;
  name: string | null;
  domainUrn: string | null;
  parentDataProductUrn: string | null;
};

/**
 * Admin GraphQL for Data Products, used for setup and for checking what the UI wrote. Runs through
 * the page's request context, so as the page's user (the admin for the default `page` fixture).
 */
export class DataProductHelper {
  private readonly gql: GraphQLHelper;

  constructor(page: Page) {
    this.gql = new GraphQLHelper(page);
  }

  private async run<T>(query: string, variables: Record<string, unknown>, label: string): Promise<T> {
    const response = await this.gql.executeQuery(query, variables);
    const errors = response.errors as unknown[] | undefined;
    if (errors?.length) {
      throw new Error(`${label} failed: ${JSON.stringify(errors)}`);
    }
    return response.data as T;
  }

  /** Create a Data Product, in a Domain when one is given. Track the returned urn with `cleanup`. */
  async createDataProduct(name: string, domainUrn?: string): Promise<string> {
    const data = await this.run<{ createDataProduct: { urn: string } | null }>(
      CREATE_DATA_PRODUCT,
      { input: { ...(domainUrn ? { domainUrn } : {}), properties: { name } } },
      'createDataProduct',
    );
    const urn = data.createDataProduct?.urn;
    if (!urn) throw new Error(`createDataProduct returned no urn for ${name}`);
    return urn;
  }

  async getDataProduct(urn: string): Promise<DataProductSnapshot> {
    const data = await this.run<{
      dataProduct: {
        urn: string;
        properties: { name: string | null; parentDataProduct: { urn: string } | null } | null;
        domain: { domain: { urn: string } | null } | null;
      } | null;
    }>(GET_DATA_PRODUCT, { urn }, 'dataProduct');
    if (!data.dataProduct) throw new Error(`Data Product ${urn} not found`);
    return {
      urn: data.dataProduct.urn,
      name: data.dataProduct.properties?.name ?? null,
      domainUrn: data.dataProduct.domain?.domain?.urn ?? null,
      parentDataProductUrn: data.dataProduct.properties?.parentDataProduct?.urn ?? null,
    };
  }

  /** Urns of the Data Products whose name is exactly `name`, as the search index has them now. */
  async searchDataProductsByName(name: string): Promise<string[]> {
    const data = await this.run<{
      searchAcrossEntities: { searchResults: { entity: { urn: string; properties?: { name?: string } | null } }[] };
    }>(SEARCH_DATA_PRODUCTS, { input: { types: ['DATA_PRODUCT'], query: name, start: 0, count: 20 } }, 'search');
    return data.searchAcrossEntities.searchResults
      .filter((r) => r.entity.properties?.name === name)
      .map((r) => r.entity.urn);
  }

  /**
   * The urn of the Data Product named `name`, waiting for search to index it. Approving a create
   * proposal gives the product a random urn, so this is how a test finds (and tracks) it.
   */
  async findDataProductUrnByName(name: string): Promise<string> {
    let urn = '';
    await expect(async () => {
      const urns = await this.searchDataProductsByName(name);
      expect(urns).toHaveLength(1);
      urn = urns[0];
    }).toPass({ timeout: TIMEOUTS.TEST_LONG });
    return urn;
  }
}
