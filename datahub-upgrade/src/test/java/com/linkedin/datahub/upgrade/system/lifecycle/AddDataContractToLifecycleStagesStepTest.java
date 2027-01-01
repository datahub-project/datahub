package com.linkedin.datahub.upgrade.system.lifecycle;

import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.ADDED;
import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.ALREADY_APPLIES;
import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.APPLIES_TO_ALL;
import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.DISABLED;
import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.MISSING;
import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.SOFT_DELETED;
import static com.linkedin.datahub.upgrade.system.lifecycle.AddDataContractToLifecycleStagesStep.STAGES;
import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME;
import static com.linkedin.metadata.service.LifecycleStages.STAGE_INFO_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.lifecycle.LifecycleStageSettings;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class AddDataContractToLifecycleStagesStepTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private static final Urn DRAFT = STAGES.get(0);
  private static final Urn IN_REVIEW = STAGES.get(1);
  private static final Urn DEPRECATED = STAGES.get(2);
  private static final Urn ARCHIVED = STAGES.get(3);

  @Mock private EntityService<?> mockEntityService;
  @Mock private UpgradeContext mockUpgradeContext;

  private final Map<Urn, List<RecordTemplate>> stored = new HashMap<>();

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    stored.clear();
    when(mockUpgradeContext.opContext()).thenReturn(OP_CONTEXT);
    when(mockEntityService.getLatestAspects(any(), anySet(), anySet(), eq(false)))
        .thenAnswer(invocation -> new HashMap<>(stored));
  }

  private static LifecycleStageTypeInfo stage(String name, List<String> entityTypes) {
    final AuditStamp created =
        new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:admin")).setTime(1L);
    final LifecycleStageTypeInfo info =
        new LifecycleStageTypeInfo()
            .setName(name)
            .setSettings(new LifecycleStageSettings().setHideInSearch(true))
            .setCreated(created)
            .setLastModified(created);
    if (entityTypes != null) {
      info.setEntityTypes(new StringArray(entityTypes));
    }
    return info;
  }

  private UpgradeStepResult run() {
    return new AddDataContractToLifecycleStagesStep(OP_CONTEXT, mockEntityService, false)
        .executable()
        .apply(mockUpgradeContext);
  }

  private List<MetadataChangeProposal> proposals() {
    final ArgumentCaptor<MetadataChangeProposal> captor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    verify(mockEntityService, atLeast(0)).ingestProposal(any(), captor.capture(), any(), eq(false));
    return captor.getAllValues();
  }

  private Map<Urn, LifecycleStageTypeInfo> writtenStages() {
    return proposals().stream()
        .filter(p -> STAGE_INFO_ASPECT_NAME.equals(p.getAspectName()))
        .collect(
            Collectors.toMap(
                MetadataChangeProposal::getEntityUrn,
                p ->
                    GenericRecordUtils.deserializeAspect(
                        p.getAspect().getValue(),
                        p.getAspect().getContentType(),
                        LifecycleStageTypeInfo.class)));
  }

  private Map<String, String> upgradeResult() {
    final List<MetadataChangeProposal> markers =
        proposals().stream()
            .filter(p -> DATA_HUB_UPGRADE_RESULT_ASPECT_NAME.equals(p.getAspectName()))
            .collect(Collectors.toList());
    assertEquals(markers.size(), 1);
    final DataHubUpgradeResult result =
        GenericRecordUtils.deserializeAspect(
            markers.get(0).getAspect().getValue(),
            markers.get(0).getAspect().getContentType(),
            DataHubUpgradeResult.class);
    assertEquals(result.getState(), DataHubUpgradeState.SUCCEEDED);
    return result.getResult();
  }

  @Test
  public void testAddsDataContractToTheBootstrappedStages() {
    for (Urn urn : STAGES) {
      stored.put(urn, List.of(stage(urn.getId(), List.of("document", "glossaryTerm"))));
    }

    assertEquals(run().result(), DataHubUpgradeState.SUCCEEDED);

    final Map<Urn, LifecycleStageTypeInfo> written = writtenStages();
    assertEquals(written.keySet(), Set.copyOf(STAGES));
    for (LifecycleStageTypeInfo info : written.values()) {
      assertEquals(
          new ArrayList<>(info.getEntityTypes()),
          List.of("document", "glossaryTerm", "dataContract"));
      // The rest of the stage is kept; only lastModified moves.
      assertTrue(info.getSettings().isHideInSearch());
      assertEquals(info.getCreated().getTime(), 1L);
      assertTrue(info.getLastModified().getTime() > 1L);
    }
    assertEquals(upgradeResult().get(DRAFT.getId()), ADDED);
  }

  @Test
  public void testSkipsAllTypesEmptySoftDeletedAndMissingStages() {
    stored.put(DRAFT, List.of(stage("Draft", null)));
    stored.put(IN_REVIEW, List.of(stage("In Review", List.of())));
    stored.put(
        DEPRECATED,
        List.of(stage("Deprecated", List.of("document")), new Status().setRemoved(true)));
    // ARCHIVED is missing.

    assertEquals(run().result(), DataHubUpgradeState.SUCCEEDED);

    assertTrue(writtenStages().isEmpty());
    final Map<String, String> result = upgradeResult();
    assertEquals(result.get(DRAFT.getId()), APPLIES_TO_ALL);
    assertEquals(result.get(IN_REVIEW.getId()), DISABLED);
    assertEquals(result.get(DEPRECATED.getId()), SOFT_DELETED);
    assertEquals(result.get(ARCHIVED.getId()), MISSING);
  }

  @Test
  public void testAStageThatAlreadyAppliesIsNotRewritten() {
    stored.put(DRAFT, List.of(stage("Draft", List.of("dataContract", "document"))));

    assertEquals(run().result(), DataHubUpgradeState.SUCCEEDED);

    assertTrue(writtenStages().isEmpty());
    assertEquals(upgradeResult().get(DRAFT.getId()), ALREADY_APPLIES);
  }

  @Test
  public void testAFailedReadWritesNothingSoTheNextUpgradeRetries() {
    when(mockEntityService.getLatestAspects(any(), anySet(), anySet(), eq(false)))
        .thenThrow(new RuntimeException("database unavailable"));

    assertEquals(run().result(), DataHubUpgradeState.FAILED);

    verify(mockEntityService, never()).ingestProposal(any(), any(), any(), anyBoolean());
  }

  @Test
  public void testRunsOnceUnlessReprocessIsSet() {
    when(mockEntityService.exists(
            any(), any(Urn.class), eq(DATA_HUB_UPGRADE_RESULT_ASPECT_NAME), anyBoolean()))
        .thenReturn(true);

    assertTrue(
        new AddDataContractToLifecycleStagesStep(OP_CONTEXT, mockEntityService, false)
            .skip(mockUpgradeContext));
    assertFalse(
        new AddDataContractToLifecycleStagesStep(OP_CONTEXT, mockEntityService, true)
            .skip(mockUpgradeContext));
  }

  @Test
  public void testDisabledUpgradeHasNoSteps() {
    assertTrue(
        new AddDataContractToLifecycleStages(OP_CONTEXT, mockEntityService, false, false)
            .steps()
            .isEmpty());
    assertEquals(
        new AddDataContractToLifecycleStages(OP_CONTEXT, mockEntityService, true, false)
            .steps()
            .size(),
        1);
  }
}
