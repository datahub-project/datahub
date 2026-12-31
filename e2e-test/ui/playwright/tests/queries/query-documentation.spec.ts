import { expect, test } from '../../fixtures/base-test';
import { GraphQLHelper } from '../../helpers/graphql-helper';
import { EntityDocumentationPage } from '../../pages/entity-documentation.page';
import { TIMEOUTS } from '../../utils/constants';
import { withRandomSuffix } from '../../utils/random';
import { DomainTag } from '../../utils/test-tags';

const SUBJECT_DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hdfs,SamplePlaywrightHdfsDataset,PROD)';

const CREATE_QUERY = `
  mutation createQuery($input: CreateQueryInput!) {
    createQuery(input: $input) {
      urn
    }
  }
`;

test.describe('Query documentation tab', () => {
  test('edits a query description', { tag: [DomainTag.Catalog] }, async ({ page, logger, logDir, cleanup }) => {
    const updatedDescription = withRandomSuffix('Query description edited');

    const created = (await new GraphQLHelper(page).executeQuery(CREATE_QUERY, {
      input: {
        properties: {
          name: withRandomSuffix('PlaywrightQuery'),
          description: 'Initial query description',
          statement: { value: 'SELECT * FROM SamplePlaywrightHdfsDataset', language: 'SQL' },
        },
        subjects: [{ datasetUrn: SUBJECT_DATASET_URN }],
      },
    })) as { data?: { createQuery?: { urn: string } } };
    const queryUrn = created.data?.createQuery?.urn;
    expect(queryUrn, JSON.stringify(created)).toBeTruthy();
    cleanup.track(queryUrn!);

    const documentationUrl = `/query/${encodeURIComponent(queryUrn!)}/Documentation`;
    await page.goto(documentationUrl);
    const docPage = new EntityDocumentationPage(page, logger, logDir);
    await expect(docPage.editDocumentationButton).toBeEnabled({ timeout: TIMEOUTS.LONG });
    await docPage.editDocumentation(updatedDescription);

    await page.goto(documentationUrl);
    await expect(page.getByTestId('documentation-tab-content').getByText(updatedDescription)).toBeVisible({
      timeout: TIMEOUTS.LONG,
    });
  });
});
