package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.lifecycle.LifecycleStageSettings;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The rule that decides a classic version set's latest member: one decision per set per batch, an
 * explicit flag on every written member, and repair when the pointer is no longer the latest.
 */
public class VersionSetLatestRuleTest {
  private static final TestEntityRegistry REGISTRY = new TestEntityRegistry();
  private static final OperationFingerprint CTX = mock(OperationFingerprint.class);

  private static final Urn SET = UrnUtils.getUrn("urn:li:versionSet:(rule-set,dataset)");
  private static final Urn OTHER_SET = UrnUtils.getUrn("urn:li:versionSet:(other-set,dataset)");
  private static final Urn NEW_SET = UrnUtils.getUrn("urn:li:versionSet:(new-set,dataset)");
  private static final Urn V1 = dataset("v1");
  private static final Urn V2 = dataset("v2");
  private static final Urn V3 = dataset("v3");
  private static final Urn HIDDEN_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT");

  private static final AspectPluginConfig VP_CONFIG =
      AspectPluginConfig.builder()
          .className(VersionPropertiesSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(List.of("UPSERT", "CREATE", "PATCH", "CREATE_ENTITY"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName("*")
                      .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                      .build(),
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName("*")
                      .aspectName(STATUS_ASPECT_NAME)
                      .build()))
          .build();

  private Map<Urn, List<RecordTemplate>> data;
  private SearchRetriever search;
  private VersionPropertiesSideEffect sideEffect;

  @BeforeMethod
  public void setup() {
    data = new HashMap<>();
    data.put(
        HIDDEN_STAGE,
        List.of(
            new LifecycleStageTypeInfo()
                .setSettings(new LifecycleStageSettings().setHideInSearch(true))));
    search = mock(SearchRetriever.class);
    sideEffect = new VersionPropertiesSideEffect().setConfig(VP_CONFIG);
  }

  @Test
  public void testResendOfTheLatestKeepsAnExplicitFlag() {
    store(V2, vp(SET, "v2", "b").setIsLatest(true));
    storeSet(SET, V2);

    List<ChangeMCP> out = run(write(V2, vp(SET, "v2", "b"), null));

    assertEquals(out.size(), 1, out.toString());
    assertFlag(out, V2, true);
  }

  @Test
  public void testMembersLinkedTogetherCreateTheSetOnceAndOnlyTheHighestIsLatest() {
    List<ChangeMCP> out =
        run(
            write(V1, vp(NEW_SET, "v1", "a"), null),
            write(V3, vp(NEW_SET, "v3", "c"), null),
            write(V2, vp(NEW_SET, "v2", "b"), null));

    assertEquals(
        out.stream()
            .filter(c -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(c.getAspectName()))
            .count(),
        1);
    assertEquals(setWrite(out).getLatest(), V3);
    assertFlag(out, V3, true);
    assertFlag(out, V1, false);
    assertFlag(out, V2, false);
  }

  @Test
  public void testDraftCreatedInTheSameBatchIsNotLatest() {
    store(V1, vp(SET, "v1", "a").setIsLatest(true));
    storeSet(SET, V1);

    List<ChangeMCP> out =
        run(
            write(V2, vp(SET, "v2", "b"), null),
            statusWrite(V2, new Status().setLifecycleStage(HIDDEN_STAGE)));

    assertTrue(out.stream().noneMatch(c -> c.getUrn().equals(SET)), out.toString());
    assertFlag(out, V2, false);
  }

  @Test
  public void testPointerAtANonMemberIsRepairedFromTheIndex() {
    // The set points at V3, which now belongs to another set; V2 is its visible top member.
    store(V3, vp(OTHER_SET, "v3", "c"));
    store(V2, vp(SET, "v2", "b"));
    storeSet(SET, V3);
    index(SET, V2);

    List<ChangeMCP> out = run(write(V1, vp(SET, "v1", "a"), null));

    assertEquals(setWrite(out).getLatest(), V2);
    assertFlag(out, V2, true);
    assertFlag(out, V1, false);
  }

  @Test
  public void testLoweringTheLatestsSortIdHandsLatestToTheNextMember() {
    store(V2, vp(SET, "v2", "b").setIsLatest(false));
    storeSet(SET, V3);
    index(SET, V2);

    List<ChangeMCP> out = run(write(V3, vp(SET, "v3", "a"), vp(SET, "v3", "c").setIsLatest(true)));

    assertEquals(setWrite(out).getLatest(), V2);
    assertFlag(out, V2, true);
    assertFlag(out, V3, false);
  }

  @Test
  public void testMemberMovingAwayHandsItsOldSetToTheNextMember() {
    store(V1, vp(SET, "v1", "a").setIsLatest(false));
    storeSet(SET, V2);
    index(SET, V1);

    List<ChangeMCP> out =
        run(write(V2, vp(OTHER_SET, "v2", "b"), vp(SET, "v2", "b").setIsLatest(true)));

    final List<VersionSetProperties> sets =
        out.stream()
            .filter(c -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(c.getAspectName()))
            .filter(c -> c.getUrn().equals(SET))
            .map(c -> c.getAspect(VersionSetProperties.class))
            .collect(Collectors.toList());
    assertEquals(sets.size(), 1, out.toString());
    assertEquals(sets.get(0).getLatest(), V1);
    assertFlag(out, V1, true);
  }

  @Test
  public void testFailedStageLookupFailsTheWrite() {
    store(V1, vp(SET, "v1", "a").setIsLatest(true));
    storeSet(SET, V1);
    store(V2, new Status().setLifecycleStage(HIDDEN_STAGE));
    MockAspectRetriever retriever = spy(retriever());
    doThrow(new IllegalStateException("stage lookup failed"))
        .when(retriever)
        .getLatestAspectObject(any(), eq(HIDDEN_STAGE), eq("lifecycleStageTypeInfo"));

    assertThrows(
        IllegalStateException.class,
        () ->
            sideEffect
                .applyMCPSideEffect(
                    CTX, List.of(write(V2, vp(SET, "v2", "b"), null)), context(retriever))
                .collect(Collectors.toList()));
  }

  @Test
  public void testLifecycleSideEffectLeavesSetsWithVersionWritesToVersionProperties() {
    store(V1, vp(SET, "v1", "a").setIsLatest(true));
    storeSet(SET, V1);
    LifecycleVersionSideEffect lifecycle =
        new LifecycleVersionSideEffect()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(LifecycleVersionSideEffect.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName("*")
                                .aspectName(STATUS_ASPECT_NAME)
                                .build(),
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName("*")
                                .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                                .build()))
                    .build());

    List<ChangeMCP> out =
        lifecycle
            .applyMCPSideEffect(
                CTX,
                List.of(
                    statusWrite(V1, new Status().setLifecycleStage(HIDDEN_STAGE)),
                    write(V2, vp(SET, "v2", "b"), null)),
                context(retriever()))
            .collect(Collectors.toList());

    assertTrue(out.isEmpty(), out.toString());
  }

  private static Urn dataset(String name) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
  }

  private static VersionProperties vp(Urn set, String label, String sortId) {
    return new VersionProperties()
        .setVersionSet(set)
        .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
        .setVersion(new VersionTag().setVersionTag(label))
        .setSortId(sortId);
  }

  private void store(Urn urn, RecordTemplate aspect) {
    data.computeIfAbsent(urn, u -> new ArrayList<>()).add(aspect);
  }

  private void storeSet(Urn set, Urn latest) {
    store(
        set,
        new VersionSetProperties()
            .setLatest(latest)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING));
  }

  /** The index lists these members of {@code set}, in this order. */
  private void index(Urn set, Urn... members) {
    final SearchEntityArray entities = new SearchEntityArray();
    Arrays.stream(members).forEach(m -> entities.add(new SearchEntity().setEntity(m)));
    when(search.scroll(anyList(), any(), isNull(), anyInt(), anyList(), any()))
        .thenReturn(new ScrollResult().setEntities(entities).setNumEntities(members.length));
  }

  private MockAspectRetriever retriever() {
    final MockAspectRetriever retriever = new MockAspectRetriever(data);
    retriever.setEntityRegistry(REGISTRY);
    return retriever;
  }

  private RetrieverContext context(MockAspectRetriever retriever) {
    return RetrieverContext.builder()
        .searchRetriever(search)
        .aspectRetriever(retriever)
        .graphRetriever(mock(GraphRetriever.class))
        .build();
  }

  private List<ChangeMCP> run(ChangeMCP... items) {
    return sideEffect
        .applyMCPSideEffect(CTX, List.of(items), context(retriever()))
        .collect(Collectors.toList());
  }

  private ChangeMCP write(
      Urn urn, VersionProperties proposed, @Nullable VersionProperties previous) {
    final MockAspectRetriever retriever = retriever();
    final EntitySpec spec = REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    final SystemAspect previousAspect = previous == null ? null : mock(SystemAspect.class);
    if (previous != null) {
      when(previousAspect.getRecordTemplate()).thenReturn(previous);
    }
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
        .entitySpec(spec)
        .aspectSpec(spec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
        .recordTemplate(proposed)
        .previousSystemAspect(previousAspect)
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(retriever);
  }

  private ChangeMCP statusWrite(Urn urn, Status status) {
    final EntitySpec spec = REGISTRY.getEntitySpec(DATASET_ENTITY_NAME);
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName(STATUS_ASPECT_NAME)
        .entitySpec(spec)
        .aspectSpec(spec.getAspectSpec(STATUS_ASPECT_NAME))
        .recordTemplate(status)
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(retriever());
  }

  private static VersionSetProperties setWrite(List<ChangeMCP> out) {
    final Optional<ChangeMCP> set =
        out.stream()
            .filter(c -> VERSION_SET_PROPERTIES_ASPECT_NAME.equals(c.getAspectName()))
            .findFirst();
    assertTrue(set.isPresent(), out.toString());
    return set.get().getAspect(VersionSetProperties.class);
  }

  private static void assertFlag(List<ChangeMCP> out, Urn urn, boolean isLatest) {
    final List<Boolean> flags =
        out.stream()
            .filter(c -> c.getUrn().equals(urn))
            .filter(c -> VERSION_PROPERTIES_ASPECT_NAME.equals(c.getAspectName()))
            .map(c -> c.getAspect(VersionProperties.class).isIsLatest())
            .collect(Collectors.toList());
    assertEquals(flags, List.of(isLatest), urn + " in " + out);
  }
}
