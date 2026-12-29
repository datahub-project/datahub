/**
 * Adding a term to a term group updates the views that show the group's children without a
 * page reload: the group's row in the sidebar gains an expand toggle, and the Contents module on
 * the group's Summary tab lists the new term.
 */

import { test } from '../../fixtures/base-test';
import { GlossaryPage } from '../../pages/glossary.page';
import { withRandomSuffix } from '../../utils/random';
import { DomainTag } from '../../utils/test-tags';

test.use({ featureName: 'glossary' });

test.describe('glossary term group children refresh', () => {
  test(
    'a term added from the Contents tab shows in the sidebar and the Contents module without a reload',
    { tag: [DomainTag.Catalog] },
    async ({ page, logger, logDir, cleanup }) => {
      // expectSidebarContainsNode retries for up to 120 s; allow overhead on top.
      test.setTimeout(240000);
      const glossaryPage = new GlossaryPage(page, logger, logDir);
      const termGroupName = withRandomSuffix('GlossaryGroup');
      const termName = withRandomSuffix('GlossaryTerm');

      await glossaryPage.navigateToGlossary();
      const termGroupUrn = await glossaryPage.createTermGroup(termGroupName);
      cleanup.track(termGroupUrn);
      await glossaryPage.expectSidebarContainsNode(termGroupUrn);

      // Open the empty group first so its Contents module and sidebar row are loaded with no children.
      await glossaryPage.navigateToGlossaryNodeByUrn(termGroupUrn);
      await glossaryPage.openContentsTab();
      const termUrn = await glossaryPage.createTermInContentsTab(termName);
      cleanup.track(termUrn);

      await glossaryPage.expectSidebarNodeExpandable(termGroupUrn);
      await glossaryPage.openSummaryTab();
      await glossaryPage.expectInContentsModule(termName);
    },
  );

  test(
    'a term moved into a nested group picked through search shows under that group without a reload',
    { tag: [DomainTag.Catalog] },
    async ({ page, logger, logDir, cleanup }) => {
      // Creating, indexing and moving three entities, each waiting on search, takes several minutes.
      test.setTimeout(480000);
      const glossaryPage = new GlossaryPage(page, logger, logDir);
      const outerGroupName = withRandomSuffix('GlossaryOuterGroup');
      const innerGroupName = withRandomSuffix('GlossaryInnerGroup');
      const termName = withRandomSuffix('GlossaryTerm');

      await glossaryPage.navigateToGlossary();
      const outerGroupUrn = await glossaryPage.createTermGroup(outerGroupName);
      cleanup.track(outerGroupUrn);
      const innerGroupUrn = await glossaryPage.createTermGroup(innerGroupName);
      cleanup.track(innerGroupUrn);

      await glossaryPage.navigateToGlossaryNodeByUrn(innerGroupUrn);
      await glossaryPage.moveCurrentEntityTo(outerGroupName);

      await glossaryPage.navigateToGlossaryNodeByUrn(outerGroupUrn);
      await glossaryPage.openContentsTab();
      const termUrn = await glossaryPage.createTermInContentsTab(termName);
      cleanup.track(termUrn);

      // On the term's page the sidebar expands the outer group, so the empty inner group's row shows.
      await glossaryPage.navigateToGlossaryTermByUrn(termUrn);
      await glossaryPage.expectSidebarContainsNode(innerGroupUrn);

      // The move modal picks its target through the search box.
      await glossaryPage.moveCurrentEntityTo(innerGroupName);
      await glossaryPage.expectSidebarNodeExpandable(innerGroupUrn);
    },
  );
});
