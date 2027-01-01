package com.linkedin.gms.factory.plugins;

import com.linkedin.metadata.Constants;
import io.datahubproject.test.plugins.DeleteHookScanner;
import org.testng.annotations.Test;

/**
 * A retired entity type is deleted without the normal delete path, so its delete hooks and side
 * effects never run. Every entity type a hook or side effect names for {@code DELETE} must be
 * protected from being retired.
 */
public class DeleteHookProtectedNamesTest {

  @Test
  public void testEveryEntityTypeWithADeleteHookIsProtected() {
    DeleteHookScanner.assertDeleteHookEntityTypesProtected(
        DeleteHookScanner.scan("com.linkedin.gms.factory"),
        Constants.DOMAIN_ENTITY_NAME,
        Constants.STRUCTURED_PROPERTY_ENTITY_NAME);
  }
}
