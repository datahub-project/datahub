package com.linkedin.metadata.authorization;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_INSTANCE_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.authorization.EntityFieldType;
import com.datahub.authorization.EntitySpec;
import com.datahub.authorization.FieldResolver;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.DataPlatformInstance;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DataPlatformInstanceWriteAuthorizationUtilsTest {

  private static final Urn PLATFORM = UrnUtils.getUrn("urn:li:dataPlatform:mysql");
  private static final Urn INSTANCE_X =
      UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:mysql,team_x)");
  private static final Urn INSTANCE_Y =
      UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:mysql,team_y)");
  private static final Urn INSTANCE_Z =
      UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:mysql,team_z)");
  private static final Urn URN_A =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.table_a,PROD)");
  private static final Urn URN_B =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.table_b,PROD)");
  private static final TestEntityRegistry TEST_REGISTRY = new TestEntityRegistry();

  private AspectRetriever aspectRetriever;
  private OperationContext opContext;
  private Map<Urn, DataPlatformInstance> stored;

  @BeforeMethod
  public void setUp() {
    stored = new HashMap<>();
    aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(aspectRetriever.getLatestAspectObjects(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : urns) {
                if (stored.containsKey(urn)) {
                  result.put(
                      urn,
                      Map.of(
                          DATA_PLATFORM_INSTANCE_ASPECT_NAME, new Aspect(stored.get(urn).data())));
                }
              }
              return result;
            });
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
  }

  @Test
  public void testSeedsWhenNoInstanceStored() {
    seed(upsert(URN_A, dpi(INSTANCE_X)));

    assertEquals(seededInstance(URN_A), Set.of(INSTANCE_X.toString()));
  }

  @Test
  public void testSeedsWhenStoredAspectHasNoInstance() {
    stored.put(URN_A, dpi(null));

    seed(upsert(URN_A, dpi(INSTANCE_X)));

    assertEquals(seededInstance(URN_A), Set.of(INSTANCE_X.toString()));
  }

  @Test
  public void testDoesNotSeedWhenInstanceStored() {
    stored.put(URN_A, dpi(INSTANCE_Y));

    seed(upsert(URN_A, dpi(INSTANCE_X)));

    assertNull(overrides(URN_A));
  }

  @Test
  public void testDoesNotSeedWithoutProposedInstance() {
    seed(upsert(URN_A, dpi(null)));

    assertNull(overrides(URN_A));
  }

  @Test
  public void testPatchResolvedAgainstStored() {
    stored.put(URN_A, dpi(null));

    seed(patch(URN_A, "add", "/instance", INSTANCE_X.toString()));

    assertEquals(seededInstance(URN_A), Set.of(INSTANCE_X.toString()));
  }

  @Test
  public void testUnresolvablePatchSeedsNothing() {
    stored.put(URN_A, dpi(null));

    seed(patch(URN_A, "replace", "/missing/field", "x"));

    assertNull(overrides(URN_A));
  }

  @Test
  public void testLastProposedValueInBatchWins() {
    seed(upsert(URN_A, dpi(INSTANCE_X)), upsert(URN_A, dpi(INSTANCE_Z)));

    assertEquals(seededInstance(URN_A), Set.of(INSTANCE_Z.toString()));
  }

  @Test
  public void testSeedsOnlyProposingUrn() {
    seed(upsert(URN_A, dpi(INSTANCE_X)), upsert(URN_B, new Status().setRemoved(false)));

    assertEquals(seededInstance(URN_A), Set.of(INSTANCE_X.toString()));
    assertNull(overrides(URN_B));
  }

  @Test
  public void testSeedKeepsExistingDomainOverride() {
    opContext
        .getAuthorizationContext()
        .putSessionResourceFieldOverride(
            spec(URN_A),
            EntityFieldType.DOMAIN,
            FieldResolver.getResolverFromValues(Set.of("urn:li:domain:d")));

    seed(upsert(URN_A, dpi(INSTANCE_X)));

    assertEquals(
        overrides(URN_A).keySet(),
        Set.of(EntityFieldType.DOMAIN, EntityFieldType.DATA_PLATFORM_INSTANCE));
  }

  @Test
  public void testNoReadWithoutProposedInstance() {
    AspectRetriever untouched = mock(AspectRetriever.class);

    DataPlatformInstanceWriteAuthorizationUtils.seedProposedInstancesForApiAuth(
        opContext, untouched, List.of(upsert(URN_B, new Status().setRemoved(false))));

    verifyNoInteractions(untouched);
    assertNull(overrides(URN_B));
  }

  @Test
  public void testSeedsFromMcps() {
    stored.put(URN_A, dpi(null));
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(URN_A)
            .setEntityType(URN_A.getEntityType())
            .setAspectName(DATA_PLATFORM_INSTANCE_ASPECT_NAME)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(dpi(INSTANCE_X)));

    DataPlatformInstanceWriteAuthorizationUtils.seedProposedInstancesFromMcps(
        opContext, TEST_REGISTRY, aspectRetriever, List.of(mcp));

    assertEquals(seededInstance(URN_A), Set.of(INSTANCE_X.toString()));
    verify(aspectRetriever).getLatestAspectObjects(any(), any(), any());
  }

  @Test
  public void testShouldUseProposedInstanceForMatch() {
    assertTrue(DataPlatformInstanceWriteAuthorizationUtils.shouldUseProposedInstanceForMatch(null));
    assertTrue(
        DataPlatformInstanceWriteAuthorizationUtils.shouldUseProposedInstanceForMatch(dpi(null)));
    assertEquals(
        DataPlatformInstanceWriteAuthorizationUtils.shouldUseProposedInstanceForMatch(
            dpi(INSTANCE_Y)),
        false);
  }

  private void seed(BatchItem... items) {
    DataPlatformInstanceWriteAuthorizationUtils.seedProposedInstancesForApiAuth(
        opContext, aspectRetriever, List.of(items));
  }

  @Nullable
  private Map<EntityFieldType, FieldResolver> overrides(Urn urn) {
    return opContext.getAuthorizationContext().getSessionResourceFieldOverrides().get(spec(urn));
  }

  private Set<String> seededInstance(Urn urn) {
    return overrides(urn)
        .get(EntityFieldType.DATA_PLATFORM_INSTANCE)
        .getFieldValuesFuture()
        .join()
        .getValues();
  }

  private static EntitySpec spec(Urn urn) {
    return new EntitySpec(urn.getEntityType(), urn.toString());
  }

  private static TestMCP upsert(Urn urn, RecordTemplate aspect) {
    AspectSpec aspectSpec = mock(AspectSpec.class);
    when(aspectSpec.getName())
        .thenReturn(
            aspect instanceof DataPlatformInstance ? DATA_PLATFORM_INSTANCE_ASPECT_NAME : "status");
    return TestMCP.builder()
        .urn(urn)
        .entitySpec(mock(com.linkedin.metadata.models.EntitySpec.class))
        .aspectSpec(aspectSpec)
        .recordTemplate(aspect)
        .changeType(ChangeType.UPSERT)
        .build();
  }

  private static BatchItem patch(Urn urn, String op, String path, Object value) {
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp(op);
    patchOp.setPath(path);
    patchOp.setValue(value);
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(urn)
            .setEntityType(urn.getEntityType())
            .setAspectName(DATA_PLATFORM_INSTANCE_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(
                GenericRecordUtils.serializePatch(
                    GenericJsonPatch.builder()
                        .patch(List.of(patchOp))
                        .forceGenericPatch(true)
                        .build(),
                    new ObjectMapper()));
    return PatchItemImpl.builder()
        .build(mcp, AuditStampUtils.createDefaultAuditStamp(), TEST_REGISTRY);
  }

  private static DataPlatformInstance dpi(@Nullable Urn instance) {
    DataPlatformInstance dpi = new DataPlatformInstance().setPlatform(PLATFORM);
    if (instance != null) {
      dpi.setInstance(instance);
    }
    return dpi;
  }
}
