package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import io.datahubproject.metadata.context.OperationContext;

/** A {@link RetiredReferenceRemover} whose removal a test gives as a lambda. */
final class TestRemovers {

  @FunctionalInterface
  interface Removal {
    RetiredReferenceRemover.Result remove(
        OperationContext opContext, Urn urn, String aspectName, RetiredReferenceRemover.Edit edit);
  }

  private TestRemovers() {}

  static RetiredReferenceRemover of(Removal removal) {
    return new RetiredReferenceRemover(mock(EntityService.class), 1) {
      @Override
      public Result remove(OperationContext opContext, Urn urn, String aspectName, Edit edit) {
        return removal.remove(opContext, urn, aspectName, edit);
      }
    };
  }
}
