package com.linkedin.metadata.entity.ebean.batch;

import static com.linkedin.metadata.Constants.OPERATION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Operation;
import com.linkedin.common.OperationType;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * With unknown data not tolerated, urns of retired entity types in an aspect being written are left
 * to the pre-commit validator, which keeps stored ones and rejects added ones. Every other urn is
 * validated as before, and timeseries aspects, which skip the pre-commit validators, still reject
 * them when the item is built.
 */
public class RetiredReferenceUrnValidationTest {

  private static final AuditStamp AUDIT_STAMP = AuditStampUtils.createDefaultAuditStamp();

  private EntityRegistry registry;

  @BeforeMethod
  public void setup() {
    registry = spy(TestOperationContexts.systemContextNoSearchAuthorization().getEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  /** Not a valid owner type either: the relationship destination check is deferred too. */
  @Test
  public void testUrnOfRetiredTypeIsLeftToThePreCommitValidator() {
    build(OWNERSHIP_ASPECT_NAME, ownership(RETIRED_ENTITY_URN));
  }

  @Test
  public void testUrnOfRetiredTypeRejectedWhenNothingIsRetired() {
    doReturn(RetiredNames.EMPTY).when(registry).getRetiredNames();

    ValidationException e =
        expectThrows(
            ValidationException.class,
            () -> build(OWNERSHIP_ASPECT_NAME, ownership(RETIRED_ENTITY_URN)));
    assertTrue(e.getMessage().contains(RETIRED_ENTITY_URN), e.getMessage());
  }

  @Test
  public void testOtherUrnsStillValidated() {
    // A type no registry has.
    expectThrows(
        ValidationException.class,
        () -> build(OWNERSHIP_ASPECT_NAME, ownership("urn:li:neverRegistered:x")));
    // A registered type that is not a valid owner.
    expectThrows(
        ValidationException.class, () -> build(OWNERSHIP_ASPECT_NAME, ownership(DATASET_URN)));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testTimeseriesAspectRejectsUrnOfRetiredType(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    Operation operation =
        new Operation()
            .setTimestampMillis(1L)
            .setLastUpdatedTimestamp(1L)
            .setOperationType(OperationType.INSERT)
            .setActor(UrnUtils.getUrn(RETIRED_ENTITY_URN));

    ValidationException e =
        expectThrows(ValidationException.class, () -> build(OPERATION_ASPECT_NAME, operation));
    assertTrue(e.getMessage().contains(RETIRED_ENTITY_URN), e.getMessage());
  }

  @Test
  public void testRegisteredUrnsUnchanged() {
    ChangeItemImpl item = build(OWNERSHIP_ASPECT_NAME, ownership("urn:li:corpuser:datahub"));
    assertEquals(item.getAspectName(), OWNERSHIP_ASPECT_NAME);
  }

  private ChangeItemImpl build(String aspectName, RecordTemplate aspect) {
    CachingAspectRetriever aspectRetriever = mock(CachingAspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    RetrieverContext retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .cachingAspectRetriever(aspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
    return ChangeItemImpl.builder()
        .urn(UrnUtils.getUrn(DATASET_URN))
        .aspectName(aspectName)
        .recordTemplate(aspect)
        .auditStamp(AUDIT_STAMP)
        .build(retrieverContext.getAspectRetriever());
  }

  private static Ownership ownership(String owner) {
    return new Ownership()
        .setOwners(
            new OwnerArray(
                new Owner()
                    .setOwner(UrnUtils.getUrn("urn:li:corpuser:datahub"))
                    .setType(OwnershipType.DATAOWNER),
                new Owner().setOwner(UrnUtils.getUrn(owner)).setType(OwnershipType.DATAOWNER)));
  }
}
