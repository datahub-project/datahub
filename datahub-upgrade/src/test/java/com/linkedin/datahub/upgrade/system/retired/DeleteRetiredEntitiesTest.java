package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.LastNonBlockingSystemUpgrade;
import java.util.List;
import org.testng.annotations.Test;

public class DeleteRetiredEntitiesTest {

  private final DeleteRetiredEntitiesStep step = mock(DeleteRetiredEntitiesStep.class);

  @Test
  public void testHasTheStepOnlyWhenTurnedOn() {
    assertEquals(new DeleteRetiredEntities(step).steps(), List.of(step));
    assertTrue(new DeleteRetiredEntities(null).steps().isEmpty());
  }

  @Test
  public void testRunsLastAndCanBeSelectedByName() {
    DeleteRetiredEntities upgrade = new DeleteRetiredEntities(step);

    assertTrue(upgrade instanceof LastNonBlockingSystemUpgrade);
    assertEquals(upgrade.id(), "DeleteRetiredEntities");
  }
}
