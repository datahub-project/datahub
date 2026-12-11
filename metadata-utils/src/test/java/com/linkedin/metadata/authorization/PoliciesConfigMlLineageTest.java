package com.linkedin.metadata.authorization;

import static org.testng.Assert.assertTrue;

import org.testng.annotations.Test;

public class PoliciesConfigMlLineageTest {

  // updateLineage needs Edit Lineage on both ends of a model edge, so a policy scoped to any of
  // these types must be able to grant it without Edit Entity.
  @Test
  public void testMlLineageResourcesGrantEditLineage() {
    for (PoliciesConfig.ResourcePrivileges resourcePrivileges :
        new PoliciesConfig.ResourcePrivileges[] {
          PoliciesConfig.ML_MODEL_PRIVILEGES,
          PoliciesConfig.ML_MODEL_GROUP_PRIVILEGES,
          PoliciesConfig.DATA_PROCESS_INSTANCE_PRIVILEGES
        }) {
      assertTrue(
          resourcePrivileges.getPrivileges().contains(PoliciesConfig.EDIT_LINEAGE_PRIVILEGE),
          resourcePrivileges.getResourceType() + " must offer Edit Lineage");
    }
    assertTrue(
        PoliciesConfig.ENTITY_RESOURCE_PRIVILEGES.contains(
            PoliciesConfig.ML_MODEL_GROUP_PRIVILEGES));
  }
}
