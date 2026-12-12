package com.mycompany.cascade;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import com.linkedin.metadata.utils.CriterionUtils;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Sample cascade from a plugin entity to the core entities it links to.
 *
 * <p>When a {@code datasetMetadata} record's {@code datasetMetadataInfo} changes, the tag it
 * carries is added to every linked dataset and removed from datasets that are no longer linked. A
 * dataset is linked either by the record itself ({@code linkedDatasets}, read from the MCL's new
 * and previous values) or by the dataset pointing at the record ({@code datasetMetadataRef}, found
 * through the graph). The work happens in {@link #postMCPSideEffect}, after the commit, so the
 * patches are written as separate MCPs and a failure here cannot roll back the user's edit.
 */
public class DatasetMetadataCascadeSideEffect extends MCPSideEffect {

  static final String DATASET_ENTITY_NAME = "dataset";
  static final String INFO_ASPECT_NAME = "datasetMetadataInfo";
  static final String DESCRIBED_BY_RELATIONSHIP = "DescribedBy";
  private static final int GRAPH_PAGE_SIZE = 1000;

  private AspectPluginConfig config;

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    // The key aspect is watched only so that deleting the whole record also delivers the old
    // datasetMetadataInfo (see the registry); the cascade itself reads that aspect alone.
    return mclItems.stream()
        .filter(item -> INFO_ASPECT_NAME.equals(item.getAspectName()))
        .flatMap(item -> cascade(item, retrieverContext).stream());
  }

  @Nonnull
  private List<MCPItem> cascade(@Nonnull MCLItem item, @Nonnull RetrieverContext retrieverContext) {
    Urn source = item.getUrn();
    DatasetMetadataInfo current =
        ChangeType.DELETE.equals(item.getChangeType())
            ? null
            : item.getAspect(DatasetMetadataInfo.class);
    DatasetMetadataInfo previous = item.getPreviousAspect(DatasetMetadataInfo.class);
    Set<Urn> incoming = incomingDatasets(source, retrieverContext.getGraphRetriever());

    return TagCascadePatches.diff(
        source,
        tagOf(previous),
        targets(previous, incoming),
        tagOf(current),
        targets(current, incoming),
        item,
        retrieverContext);
  }

  @Nullable
  private static Urn tagOf(@Nullable DatasetMetadataInfo info) {
    return info == null || !info.hasTag() ? null : info.getTag();
  }

  @Nonnull
  private static Set<Urn> targets(@Nullable DatasetMetadataInfo info, @Nonnull Set<Urn> incoming) {
    if (info == null) {
      // A deleted record still un-tags the datasets that point at it.
      return incoming;
    }
    Set<Urn> targets = new LinkedHashSet<>(info.getLinkedDatasets());
    targets.addAll(incoming);
    return targets;
  }

  /**
   * Datasets whose {@code datasetMetadataRef} points at {@code source}. Reads the graph index, so a
   * link written moments before may not be visible yet.
   */
  @Nonnull
  private static Set<Urn> incomingDatasets(
      @Nonnull Urn source, @Nonnull GraphRetriever graphRetriever) {
    Set<Urn> datasets = new LinkedHashSet<>();
    Filter anchor =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                CriterionUtils.buildCriterion(
                                    "urn", Condition.EQUAL, source.toString())))));
    Filter none = new Filter().setOr(new ConjunctiveCriterionArray());
    RelationshipFilter incoming =
        new RelationshipFilter()
            .setDirection(RelationshipDirection.INCOMING)
            .setOr(new ConjunctiveCriterionArray());
    graphRetriever.consumeRelatedEntities(
        page -> {
          for (RelatedEntities edge : page.getEntities()) {
            Urn dataset = UrnUtils.getUrn(edge.getSourceUrn());
            if (DATASET_ENTITY_NAME.equals(dataset.getEntityType())) {
              datasets.add(dataset);
            }
          }
          return false;
        },
        null,
        anchor,
        null,
        none,
        Collections.singleton(DESCRIBED_BY_RELATIONSHIP),
        incoming,
        Collections.emptyList(),
        GRAPH_PAGE_SIZE,
        null,
        null);
    return datasets;
  }

  @Nonnull
  @Override
  public AspectPluginConfig getConfig() {
    return config;
  }

  @Override
  public DatasetMetadataCascadeSideEffect setConfig(@Nonnull AspectPluginConfig config) {
    this.config = config;
    return this;
  }
}
