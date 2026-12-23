package com.linkedin.metadata.aspect.plugins;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import org.testng.annotations.Test;

public class VersionSnapshotChokePointTest {

  private static final Urn LIVE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");

  private static final AspectPluginConfig CONFIG =
      AspectPluginConfig.builder()
          .className("test")
          .enabled(true)
          .supportedOperations(List.of("UPSERT"))
          .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
          .build();

  @Getter
  @Setter
  @Accessors(chain = true)
  private static class RecordingValidator extends AspectPayloadValidator {
    private AspectPluginConfig config;
    private final boolean optIn;
    final List<Urn> proposed = new ArrayList<>();
    final List<Urn> preCommit = new ArrayList<>();

    RecordingValidator(boolean optIn) {
      this.optIn = optIn;
      this.config = CONFIG;
    }

    @Override
    protected boolean appliesToVersionSnapshots() {
      return optIn;
    }

    @Override
    protected Stream<AspectValidationException> validateProposedAspects(
        @Nonnull OperationFingerprint ctx,
        @Nonnull Collection<? extends BatchItem> items,
        @Nonnull RetrieverContext retrieverContext) {
      items.forEach(i -> proposed.add(i.getUrn()));
      return Stream.empty();
    }

    @Override
    protected Stream<AspectValidationException> validatePreCommitAspects(
        @Nonnull OperationFingerprint ctx,
        @Nonnull Collection<ChangeMCP> items,
        @Nonnull RetrieverContext retrieverContext) {
      items.forEach(i -> preCommit.add(i.getUrn()));
      return Stream.empty();
    }
  }

  @Getter
  @Setter
  @Accessors(chain = true)
  private static class RecordingHook extends MutationHook {
    private AspectPluginConfig config;
    private final boolean optIn;
    final List<Urn> written = new ArrayList<>();
    final List<Urn> proposals = new ArrayList<>();

    RecordingHook(boolean optIn) {
      this.optIn = optIn;
      this.config = CONFIG;
    }

    @Override
    protected boolean appliesToVersionSnapshots() {
      return optIn;
    }

    @Override
    protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
        @Nonnull OperationFingerprint ctx,
        @Nonnull Collection<ChangeMCP> items,
        @Nonnull RetrieverContext retrieverContext) {
      items.forEach(i -> written.add(i.getUrn()));
      return Stream.empty();
    }

    @Override
    protected Stream<MCPItem> proposalMutation(
        @Nonnull OperationFingerprint ctx,
        @Nonnull Collection<MCPItem> items,
        @Nonnull RetrieverContext retrieverContext) {
      items.forEach(i -> proposals.add(i.getUrn()));
      return Stream.empty();
    }
  }

  private static ChangeMCP change(Urn urn, SystemMetadata systemMetadata) {
    ChangeMCP item = mock(ChangeMCP.class);
    wire(item, urn, systemMetadata);
    return item;
  }

  private static MCPItem proposal(Urn urn, SystemMetadata systemMetadata) {
    MCPItem item = mock(MCPItem.class);
    wire(item, urn, systemMetadata);
    return item;
  }

  private static void wire(BatchItem item, Urn urn, SystemMetadata systemMetadata) {
    EntitySpec spec = mock(EntitySpec.class);
    when(spec.getName()).thenReturn(urn.getEntityType());
    when(item.getUrn()).thenReturn(urn);
    when(item.getAspectName()).thenReturn("globalTags");
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getEntitySpec()).thenReturn(spec);
    when(item.getSystemMetadata()).thenReturn(systemMetadata);
  }

  private static SystemMetadata markedFor(Urn urn) {
    return VersionSnapshotMarker.mark(new SystemMetadata(), urn);
  }

  @Test
  public void testValidatorsSkipSnapshotRowsUnlessTheyOptIn() {
    RetrieverContext retriever = mock(RetrieverContext.class);
    OperationFingerprint ctx = OperationFingerprint.EMPTY;
    List<ChangeMCP> items =
        List.of(
            change(LIVE, new SystemMetadata()),
            change(SNAPSHOT, markedFor(SNAPSHOT)),
            // A marker naming another URN (copied onto a side-effect item) is a normal row.
            change(LIVE, markedFor(SNAPSHOT)));
    RecordingValidator plain = new RecordingValidator(false);
    RecordingValidator optedIn = new RecordingValidator(true);

    plain.validateProposed(ctx, items, retriever, null).count();
    plain.validatePreCommit(ctx, items, retriever).count();
    optedIn.validateProposed(ctx, items, retriever, null).count();

    assertEquals(plain.proposed, List.of(LIVE, LIVE));
    assertEquals(plain.preCommit, List.of(LIVE, LIVE));
    assertEquals(optedIn.proposed, List.of(LIVE, SNAPSHOT, LIVE));
  }

  @Test
  public void testWriteMutationsSkipSnapshotRowsUnlessTheyOptIn() {
    RetrieverContext retriever = mock(RetrieverContext.class);
    OperationFingerprint ctx = OperationFingerprint.EMPTY;
    List<ChangeMCP> writes =
        List.of(change(LIVE, new SystemMetadata()), change(SNAPSHOT, markedFor(SNAPSHOT)));
    List<MCPItem> proposals =
        List.of(proposal(LIVE, new SystemMetadata()), proposal(SNAPSHOT, markedFor(SNAPSHOT)));
    RecordingHook plain = new RecordingHook(false);
    RecordingHook optedIn = new RecordingHook(true);

    plain.applyWriteMutation(ctx, writes, retriever).collect(Collectors.toList());
    plain.applyProposalMutation(ctx, proposals, retriever).collect(Collectors.toList());
    optedIn.applyWriteMutation(ctx, writes, retriever).collect(Collectors.toList());
    optedIn.applyProposalMutation(ctx, proposals, retriever).collect(Collectors.toList());

    assertEquals(plain.written, List.of(LIVE));
    // Proposal mutations see every item: the batch would drop a proposal no hook returns.
    assertEquals(plain.proposals, List.of(LIVE, SNAPSHOT));
    assertEquals(optedIn.written, List.of(LIVE, SNAPSHOT));
    assertEquals(optedIn.proposals, List.of(LIVE, SNAPSHOT));
  }
}
