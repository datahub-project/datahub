package com.linkedin.metadata.authorization;

import static org.testng.Assert.assertTrue;

import org.testng.annotations.Test;

public class PoliciesConfigDatasetDataContractTest {

  @Test
  public void testDatasetPrivilegesIncludeEditDataContract() {
    assertTrue(
        PoliciesConfig.DATASET_PRIVILEGES
            .getPrivileges()
            .contains(PoliciesConfig.EDIT_ENTITY_DATA_CONTRACT_PRIVILEGE),
        "Datasets must allow EDIT_ENTITY_DATA_CONTRACT so policies can grant contract editing");
  }
}
