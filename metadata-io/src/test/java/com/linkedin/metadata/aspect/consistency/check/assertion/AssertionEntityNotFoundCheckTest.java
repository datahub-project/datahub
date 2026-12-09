package com.linkedin.metadata.aspect.consistency.check.assertion;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.FreshnessAssertionInfo;
import com.linkedin.assertion.FreshnessAssertionType;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.aspect.consistency.ConsistencyIssue;
import com.linkedin.metadata.aspect.consistency.check.CheckContext;
import com.linkedin.metadata.aspect.consistency.fix.ConsistencyFixType;
import com.linkedin.metadata.aspect.consistency.fix.HardDeleteEntityFix;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class AssertionEntityNotFoundCheckTest {

  @Mock private EntityService<?> mockEntityService;

  private OperationContext opContext;
  private CheckContext checkContext;
  private AssertionEntityNotFoundCheck check;

  private static final Urn TEST_ASSERTION_URN = UrnUtils.getUrn("urn:li:assertion:notFound123");
  private static final Urn TEST_ENTITY_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,notFound,PROD)");

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    EntityRegistry entityRegistry = TestOperationContexts.defaultEntityRegistry();
    opContext = TestOperationContexts.systemContextNoSearchAuthorization(entityRegistry);
    checkContext =
        CheckContext.builder().operationContext(opContext).entityService(mockEntityService).build();
    check = new AssertionEntityNotFoundCheck(entityRegistry);
  }

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testGetId() {
    assertEquals(check.getId(), "assertion-entity-not-found");
  }

  @Test
  public void testEntityExists_NoIssue() {
    when(mockEntityService.exists(eq(opContext), eq(TEST_ENTITY_URN), eq(true))).thenReturn(true);

    List<ConsistencyIssue> issues =
        check.check(checkContext, Map.of(TEST_ASSERTION_URN, assertionResponse(TEST_ENTITY_URN)));

    assertTrue(issues.isEmpty());
    // check() swallows exceptions, so confirm the lookup actually ran with the expected arguments.
    verify(mockEntityService).exists(eq(opContext), eq(TEST_ENTITY_URN), eq(true));
  }

  @Test
  public void testEntityHardDeleted_HardDeleteIssue() {
    when(mockEntityService.exists(eq(opContext), eq(TEST_ENTITY_URN), eq(true))).thenReturn(false);

    List<ConsistencyIssue> issues =
        check.check(checkContext, Map.of(TEST_ASSERTION_URN, assertionResponse(TEST_ENTITY_URN)));

    assertEquals(issues.size(), 1);
    ConsistencyIssue issue = issues.get(0);
    assertEquals(issue.getFixType(), ConsistencyFixType.HARD_DELETE);
    assertNotNull(issue.getHardDeleteUrns());
    assertTrue(issue.getHardDeleteUrns().contains(TEST_ASSERTION_URN));
    // The fix re-reads the target before deleting, so a re-created target keeps the assertion.
    assertEquals(
        issue.getMetadata().get(HardDeleteEntityFix.REQUIRE_ABSENT_URN),
        TEST_ENTITY_URN.toString());
  }

  @Test
  public void testNoEntityUrnAndNestedTargetMissing_HardDeleteIssue() {
    when(mockEntityService.exists(eq(opContext), eq(TEST_ENTITY_URN), eq(true))).thenReturn(false);

    List<ConsistencyIssue> issues =
        check.check(checkContext, Map.of(TEST_ASSERTION_URN, assertionResponse(null)));

    assertEquals(issues.size(), 1);
    assertEquals(issues.get(0).getFixType(), ConsistencyFixType.HARD_DELETE);
    assertTrue(issues.get(0).getHardDeleteUrns().contains(TEST_ASSERTION_URN));
  }

  @Test
  public void testNoEntityUrnAndNoSubProperty_Skipped() {
    AssertionInfo noTarget = new AssertionInfo().setType(AssertionType.FRESHNESS);

    List<ConsistencyIssue> issues =
        check.check(checkContext, Map.of(TEST_ASSERTION_URN, responseWith(noTarget)));

    assertTrue(issues.isEmpty());
    verify(mockEntityService, never())
        .exists(any(OperationContext.class), any(Urn.class), anyBoolean());
  }

  private EntityResponse assertionResponse(Urn entityUrn) {
    return responseWith(freshnessInfo(entityUrn));
  }

  private EntityResponse responseWith(AssertionInfo info) {
    EntityResponse response = new EntityResponse();
    response.setUrn(TEST_ASSERTION_URN);
    response.setEntityName(ASSERTION_ENTITY_NAME);

    EnvelopedAspectMap aspects = new EnvelopedAspectMap();

    EnvelopedAspect statusAspect = new EnvelopedAspect();
    statusAspect.setValue(new Aspect(new Status().setRemoved(false).data()));
    aspects.put(STATUS_ASPECT_NAME, statusAspect);

    EnvelopedAspect infoAspect = new EnvelopedAspect();
    infoAspect.setValue(new Aspect(info.data()));
    aspects.put(ASSERTION_INFO_ASPECT_NAME, infoAspect);

    response.setAspects(aspects);
    return response;
  }

  private AssertionInfo freshnessInfo(Urn entityUrn) {
    AssertionInfo info = new AssertionInfo();
    info.setType(AssertionType.FRESHNESS);
    FreshnessAssertionInfo freshness = new FreshnessAssertionInfo();
    freshness.setType(FreshnessAssertionType.DATASET_CHANGE);
    freshness.setEntity(TEST_ENTITY_URN);
    info.setFreshnessAssertion(freshness);
    if (entityUrn != null) {
      info.setEntityUrn(entityUrn);
    }
    return info;
  }
}
