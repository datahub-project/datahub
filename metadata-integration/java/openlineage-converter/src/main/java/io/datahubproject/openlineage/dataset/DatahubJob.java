package io.datahubproject.openlineage.dataset;

import static io.datahubproject.openlineage.converter.OpenLineageToDataHub.*;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.DataJobUrnArray;
import com.linkedin.common.DataPlatformInstance;
import com.linkedin.common.DatasetUrnArray;
import com.linkedin.common.Edge;
import com.linkedin.common.EdgeArray;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.Operation;
import com.linkedin.common.Owner;
import com.linkedin.common.Ownership;
import com.linkedin.common.Status;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.DataFlowUrn;
import com.linkedin.common.urn.DataJobUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.DataTemplate;
import com.linkedin.data.template.GetMode;
import com.linkedin.data.template.StringMap;
import com.linkedin.datajob.DataFlowInfo;
import com.linkedin.datajob.DataJobInfo;
import com.linkedin.datajob.DataJobInputOutput;
import com.linkedin.dataprocess.DataProcessInstanceInput;
import com.linkedin.dataprocess.DataProcessInstanceOutput;
import com.linkedin.dataprocess.DataProcessInstanceProperties;
import com.linkedin.dataprocess.DataProcessInstanceRelationships;
import com.linkedin.dataprocess.DataProcessInstanceRunEvent;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.FineGrainedLineage;
import com.linkedin.dataset.FineGrainedLineageArray;
import com.linkedin.dataset.Upstream;
import com.linkedin.dataset.UpstreamArray;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.domain.Domains;
import com.linkedin.metadata.aspect.patch.builder.DataFlowInfoPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataJobInfoPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataJobInputOutputPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstanceInputPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstanceOutputPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstancePropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DataProcessInstanceRelationshipsPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DatasetPropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DocumentationPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.GlobalTagsPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.InstitutionalMemoryPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.OwnershipPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.UpstreamLineagePatchBuilder;
import com.linkedin.metadata.key.DatasetKey;
import com.linkedin.mxe.MetadataChangeProposal;
import datahub.event.EventFormatter;
import datahub.event.MetadataChangeProposalWrapper;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

@EqualsAndHashCode
@Getter
@Setter
@Builder
@ToString
@Slf4j
public class DatahubJob {
  public static final String DATASET_ENTITY_TYPE = "dataset";
  public static final String DATA_FLOW_ENTITY_TYPE = "dataFlow";
  public static final String DATA_PROCESS_INSTANCE_ENTITY_TYPE = "dataProcessInstance";
  public static final String DATAJOB_ENTITY_TYPE = "dataJob";
  DataFlowUrn flowUrn;
  DataFlowInfo dataFlowInfo;
  DataJobUrn jobUrn;
  DataJobInfo jobInfo;
  Ownership jobOwnership;
  InstitutionalMemory jobInstitutionalMemory;
  GlobalTags flowGlobalTags;
  GlobalTags jobGlobalTags;
  Domains flowDomains;
  Domains jobDomains;
  DataPlatformInstance flowPlatformInstance;
  DataPlatformInstance jobPlatformInstance;
  DataProcessInstanceRunEvent dataProcessInstanceRunEvent;
  DataProcessInstanceProperties dataProcessInstanceProperties;
  DataProcessInstanceRelationships dataProcessInstanceRelationships;
  Urn dataProcessInstanceUrn;

  /**
   * Write DataFlowInfo and DataJobInfo as field-level patches rather than whole aspects. A JobEvent
   * knows only a job's name, type and jobType facet; upserting from it would erase the flow
   * description and the run-derived properties a RunEvent stored for the same job.
   */
  boolean patchInfoAspects;

  final Set<DatahubDataset> inSet = new TreeSet<>(new DataSetComparator());
  final Set<DatahubDataset> outSet = new TreeSet<>(new DataSetComparator());
  final Set<DataJobUrn> parentJobs = new TreeSet<>(new DataJobUrnComparator());
  final Map<String, String> datasetProperties = new HashMap<>();
  long startTime;
  long endTime;
  long eventTime;
  final EventFormatter eventFormatter = new EventFormatter();

  public static MetadataChangeProposalWrapper materializeDataset(DatasetUrn datasetUrn) {
    DatasetKey datasetAspect = new DatasetKey();
    // getEnv keeps a custom env, which the FabricType accessor would turn into $UNKNOWN.
    FabricTypeNames.set(datasetAspect, "origin", datasetUrn.getEnv());
    datasetAspect
        .setName(datasetUrn.getDatasetNameEntity())
        .setPlatform(new DataPlatformUrn(datasetUrn.getPlatformEntity().getPlatformNameEntity()));

    return MetadataChangeProposalWrapper.create(
        b ->
            b.entityType(DATASET_ENTITY_TYPE).entityUrn(datasetUrn).upsert().aspect(datasetAspect));
  }

  /**
   * Emits the aspects for a single dataset with no job or run attached — the OpenLineage {@code
   * DatasetEvent} path. Mirrors what {@link #processUpstreams} does per dataset, minus the lineage
   * edges, which need a job to hang from.
   */
  public static List<MetadataChangeProposal> datasetOnlyMcps(
      DatahubDataset dataset, DatahubOpenlineageConfig config) throws IOException {
    DatahubJob shell = DatahubJob.builder().build();
    List<MetadataChangeProposal> mcps = new ArrayList<>();
    if (config.isMaterializeDataset()) {
      mcps.add(shell.eventFormatter.convert(materializeDataset(dataset.getUrn())));
      shell.generateStatus(dataset.getUrn(), DATASET_ENTITY_TYPE, mcps);
    }
    if (dataset.getSchemaMetadata() != null && config.isIncludeSchemaMetadata()) {
      shell.addAspectToMcps(
          dataset.getUrn(), DATASET_ENTITY_TYPE, dataset.getSchemaMetadata(), mcps);
    }
    shell.addDatasetFacetAspects(dataset, mcps);
    return mcps;
  }

  public List<MetadataChangeProposal> toMcps(DatahubOpenlineageConfig config) throws IOException {
    List<MetadataChangeProposal> mcps = new ArrayList<>();

    // Generate and add DataFlow Aspect
    log.debug("Generating MCPs for job: {}", jobUrn);
    if (patchInfoAspects) {
      mcps.add(dataFlowInfoPatch());
    } else {
      addAspectToMcps(flowUrn, DATA_FLOW_ENTITY_TYPE, dataFlowInfo, mcps);
    }
    generateStatus(flowUrn, DATA_FLOW_ENTITY_TYPE, mcps);

    // Generate and add PlatformInstance Aspect
    if (flowPlatformInstance != null) {
      addAspectToMcps(flowUrn, DATA_FLOW_ENTITY_TYPE, flowPlatformInstance, mcps);
    }
    // The DataJob needs its own DataPlatformInstance aspect: it inherits the instance via the
    // parent
    // DataFlow URN, but the aspect drives the platform-instance facet/search on the job entity.
    if (jobPlatformInstance != null) {
      addAspectToMcps(jobUrn, DATAJOB_ENTITY_TYPE, jobPlatformInstance, mcps);
    }

    // Generate and add Properties Aspect
    StringMap customProperties = new StringMap();
    if (!jobInfo.getCustomProperties().isEmpty()) {
      customProperties.putAll(jobInfo.getCustomProperties());
    }

    if (startTime > 0) {
      customProperties.put("startTime", String.valueOf(Instant.ofEpochMilli(startTime)));
    }

    if (endTime > 0) {
      customProperties.put("endTime", String.valueOf(Instant.ofEpochMilli(endTime)));
    }
    log.debug("Setting custom properties for job: {}", jobUrn);
    jobInfo.setCustomProperties(customProperties);
    if (patchInfoAspects) {
      mcps.add(dataJobInfoPatch());
    } else {
      addAspectToMcps(jobUrn, DATAJOB_ENTITY_TYPE, jobInfo, mcps);
    }
    generateStatus(jobUrn, DATAJOB_ENTITY_TYPE, mcps);

    // Generate and add tags Aspect. Airflow DAG tags stay on the DataFlow (backward compatible);
    // OpenLineage TagsJobFacet tags and OwnershipJobFacet owners are job facets, so they go on the
    // DataJob.
    generateGlobalTagsAspect(flowUrn, DATA_FLOW_ENTITY_TYPE, flowGlobalTags, config, mcps);
    generateGlobalTagsAspect(jobUrn, DATAJOB_ENTITY_TYPE, jobGlobalTags, config, mcps);
    generateOwnershipAspect(jobUrn, DATAJOB_ENTITY_TYPE, jobOwnership, config, mcps);
    generateInstitutionalMemoryPatch(jobUrn, jobInstitutionalMemory, mcps);

    // Generate and add domain Aspect
    generateDomainsAspect(flowUrn, DATA_FLOW_ENTITY_TYPE, flowDomains, mcps);
    generateDomainsAspect(jobUrn, DATAJOB_ENTITY_TYPE, jobDomains, mcps);

    log.debug(
        "Adding input and output to {} Number of outputs: {}, Number of inputs {}",
        jobUrn,
        outSet.size(),
        inSet.size());

    // Generate Input and Outputs
    // A dataset that is both read and written appears in both sets and would emit its facet
    // aspects twice.
    Set<String> emittedFacetAspects = new HashSet<>();
    Pair<UrnArray, EdgeArray> inputsTuple = processUpstreams(config, mcps, emittedFacetAspects);
    UrnArray inputUrnArray = inputsTuple.getLeft();
    EdgeArray inputEdges = inputsTuple.getRight();

    Pair<UrnArray, EdgeArray> outputTuple = processDownstreams(config, mcps, emittedFacetAspects);
    UrnArray outputUrnArray = outputTuple.getLeft();
    EdgeArray outputEdges = outputTuple.getRight();

    // Generate and add DataJobInputOutput Aspect
    generateDataJobInputOutputMcp(inputEdges, outputEdges, config, mcps);

    // Generate and add DataProcessInstance Aspect. JobEvents carry no run, so there is no
    // process instance to describe.
    if (dataProcessInstanceUrn != null) {
      generateDataProcessInstanceMcp(inputUrnArray, outputUrnArray, config, mcps);
    }

    log.debug("Mcp generation finished for urn {}", jobUrn);
    return mcps;
  }

  /**
   * Name is always written because it is required: when the patch creates the aspect, the template
   * starts from an empty record and the result must still validate. Optional fields are only
   * written when present, so an absent one never clears what another event stored.
   */
  private MetadataChangeProposal dataFlowInfoPatch() {
    DataFlowInfoPatchBuilder builder =
        new DataFlowInfoPatchBuilder().urn(flowUrn).setName(dataFlowInfo.getName());
    if (dataFlowInfo.getDescription() != null) {
      builder.setDescription(dataFlowInfo.getDescription());
    }
    if (dataFlowInfo.getCustomProperties() != null) {
      dataFlowInfo.getCustomProperties().forEach(builder::addCustomProperty);
    }
    return builder.build();
  }

  /** Same contract as {@link #dataFlowInfoPatch()}; DataJobInfo also requires a type. */
  private MetadataChangeProposal dataJobInfoPatch() {
    DataJobInfoPatchBuilder builder =
        new DataJobInfoPatchBuilder()
            .urn(jobUrn)
            .setName(jobInfo.getName())
            .setType(jobInfo.getType().getString())
            .setFlowUrn(jobInfo.getFlowUrn());
    if (jobInfo.getDescription() != null) {
      builder.setDescription(jobInfo.getDescription());
    }
    if (jobInfo.getCreated() != null) {
      builder.setCreated(jobInfo.getCreated());
    }
    if (jobInfo.getCustomProperties() != null) {
      jobInfo.getCustomProperties().forEach(builder::addCustomProperty);
    }
    return builder.build();
  }

  private FineGrainedLineageArray mergeFinegrainedLineages() {
    FineGrainedLineageArray fgls = new FineGrainedLineageArray();

    for (DatahubDataset dataset : inSet) {
      if (dataset.lineage != null && dataset.lineage.getFineGrainedLineages() != null) {
        dataset.lineage.getFineGrainedLineages().stream()
            .filter(Objects::nonNull)
            .forEach(fgls::add);
      }
    }

    for (DatahubDataset dataset : outSet) {
      if (dataset.lineage != null && dataset.lineage.getFineGrainedLineages() != null) {
        dataset.lineage.getFineGrainedLineages().stream()
            .filter(Objects::nonNull)
            .forEach(fgls::add);
      }
    }

    return fgls;
  }

  private void generateDataJobInputOutputMcp(
      EdgeArray inputEdges,
      EdgeArray outputEdges,
      DatahubOpenlineageConfig config,
      List<MetadataChangeProposal> mcps) {

    DataJobInputOutput dataJobInputOutput = new DataJobInputOutput();
    log.debug("Adding DataJob edges to {}", jobUrn);

    // Skip an empty dataJobInputOutput only in PATCH mode. When coalesced emission fires on early
    // events (e.g., START), all sets are empty; without this skip the all-empty case falls through
    // to the UPSERT branch below (the PATCH branch requires a non-empty set), creating the aspect
    // with empty arrays that a later PATCH cannot override, losing edges. In UPSERT mode the
    // reverse
    // holds: emitting the empty aspect is the only way to clear edges a job legitimately no longer
    // has, so it must not be skipped.
    if (config.isUsePatch()
        && inputEdges.isEmpty()
        && outputEdges.isEmpty()
        && parentJobs.isEmpty()) {
      log.debug("Skipping empty dataJobInputOutput PATCH for {} - no edges to emit yet", jobUrn);
      return;
    }

    if (config.isUsePatch() && (!parentJobs.isEmpty() || !inSet.isEmpty() || !outSet.isEmpty())) {
      DataJobInputOutputPatchBuilder dataJobInputOutputPatchBuilder =
          new DataJobInputOutputPatchBuilder().urn(jobUrn);
      for (DatahubDataset dataset : inSet) {
        dataJobInputOutputPatchBuilder.addInputDatasetEdge(dataset.getUrn());
      }
      for (DatahubDataset dataset : outSet) {
        dataJobInputOutputPatchBuilder.addOutputDatasetEdge(dataset.getUrn());
      }
      for (DataJobUrn parentJob : parentJobs) {
        dataJobInputOutputPatchBuilder.addInputDatajobEdge(parentJob);
      }

      FineGrainedLineageArray fgls = mergeFinegrainedLineages();
      fgls.forEach(
          fgl -> {
            Objects.requireNonNull(fgl.getUpstreams())
                .forEach(
                    upstream -> {
                      Objects.requireNonNull(fgl.getDownstreams())
                          .forEach(
                              downstream -> {
                                dataJobInputOutputPatchBuilder.addFineGrainedUpstreamField(
                                    upstream,
                                    fgl.getConfidenceScore(),
                                    StringUtils.defaultIfEmpty(
                                        fgl.getTransformOperation(), "TRANSFORM"),
                                    downstream,
                                    fgl.getQuery());
                              });
                    });
          });

      MetadataChangeProposal dataJobInputOutputMcp = dataJobInputOutputPatchBuilder.build();
      log.debug(
          "dataJobInputOutputMcp: {}",
          Objects.requireNonNull(dataJobInputOutputMcp.getAspect())
              .getValue()
              .asString(Charset.defaultCharset()));
      mcps.add(dataJobInputOutputMcp);

    } else {
      FineGrainedLineageArray fgls = mergeFinegrainedLineages();
      dataJobInputOutput.setFineGrainedLineages(fgls);
      dataJobInputOutput.setInputDatasetEdges(inputEdges);
      dataJobInputOutput.setInputDatasets(new DatasetUrnArray());
      dataJobInputOutput.setOutputDatasetEdges(outputEdges);
      dataJobInputOutput.setOutputDatasets(new DatasetUrnArray());
      DataJobUrnArray parentDataJobUrnArray = new DataJobUrnArray();
      parentDataJobUrnArray.addAll(parentJobs);

      log.debug(
          "Adding input data jobs {} Number of jobs: {}", jobUrn, parentDataJobUrnArray.size());
      dataJobInputOutput.setInputDatajobs(parentDataJobUrnArray);
      addAspectToMcps(jobUrn, DATAJOB_ENTITY_TYPE, dataJobInputOutput, mcps);
    }
  }

  private void generateDataProcessInstanceMcp(
      UrnArray inputUrnArray,
      UrnArray outputUrnArray,
      DatahubOpenlineageConfig config,
      List<MetadataChangeProposal> mcps) {
    if (config.isUsePatch()) {
      // Each event of a run lists only the datasets it saw, so a COMPLETE that omits the inputs a
      // START declared must not clear them. Patches add; an event with none adds nothing.
      if (!inputUrnArray.isEmpty()) {
        DataProcessInstanceInputPatchBuilder inputPatch =
            new DataProcessInstanceInputPatchBuilder().urn(dataProcessInstanceUrn);
        inputUrnArray.forEach(inputPatch::addInput);
        mcps.add(inputPatch.build());
      }
      if (!outputUrnArray.isEmpty()) {
        DataProcessInstanceOutputPatchBuilder outputPatch =
            new DataProcessInstanceOutputPatchBuilder().urn(dataProcessInstanceUrn);
        outputUrnArray.forEach(outputPatch::addOutput);
        mcps.add(outputPatch.build());
      }
    } else {
      DataProcessInstanceInput dataProcessInstanceInput = new DataProcessInstanceInput();
      dataProcessInstanceInput.setInputs(inputUrnArray);

      DataProcessInstanceOutput dataProcessInstanceOutput = new DataProcessInstanceOutput();
      dataProcessInstanceOutput.setOutputs(outputUrnArray);

      addAspectToMcps(
          dataProcessInstanceUrn,
          DATA_PROCESS_INSTANCE_ENTITY_TYPE,
          dataProcessInstanceInput,
          mcps);
      addAspectToMcps(
          dataProcessInstanceUrn,
          DATA_PROCESS_INSTANCE_ENTITY_TYPE,
          dataProcessInstanceOutput,
          mcps);
    }

    if (dataProcessInstanceProperties != null) {
      log.debug("Adding dataProcessInstanceProperties to {}", jobUrn);
      if (config.isUsePatch()) {
        mcps.add(dataProcessInstancePropertiesPatch());
      } else {
        addAspectToMcps(
            dataProcessInstanceUrn,
            DATA_PROCESS_INSTANCE_ENTITY_TYPE,
            dataProcessInstanceProperties,
            mcps);
      }
    }

    generateDataProcessInstanceRunEvent(mcps);
    generateDataProcessInstanceRelationship(config, mcps);
  }

  /**
   * Each event of a run carries only the run facets it happened to have, so a whole-aspect write
   * per event would drop the nominal time, external query or error properties an earlier event
   * reported. The custom properties are patched key by key; name and created are still written
   * because they are required when the patch creates the aspect. Gated on usePatch because a server
   * without the dataProcessInstanceProperties patch template rejects the patch.
   */
  private MetadataChangeProposal dataProcessInstancePropertiesPatch() {
    DataProcessInstancePropertiesPatchBuilder builder =
        new DataProcessInstancePropertiesPatchBuilder()
            .urn(dataProcessInstanceUrn)
            .setName(dataProcessInstanceProperties.getName())
            .setCreated(dataProcessInstanceProperties.getCreated());
    if (dataProcessInstanceProperties.getType() != null) {
      builder.setType(dataProcessInstanceProperties.getType());
    }
    if (dataProcessInstanceProperties.getExternalUrl() != null) {
      builder.setExternalUrl(dataProcessInstanceProperties.getExternalUrl().toString());
    }
    if (dataProcessInstanceProperties.getCustomProperties() != null) {
      dataProcessInstanceProperties.getCustomProperties().forEach(builder::addCustomProperty);
    }
    return builder.build();
  }

  private void deleteOldDatasetLineage(
      DatahubDataset dataset, DatahubOpenlineageConfig config, List<MetadataChangeProposal> mcps) {
    if (dataset.getLineage() != null) {
      if (config.isUsePatch()) {
        if (!dataset.getLineage().getUpstreams().isEmpty()) {
          UpstreamLineagePatchBuilder upstreamLineagePatchBuilder =
              new UpstreamLineagePatchBuilder().urn(dataset.getUrn());
          for (Upstream upstream : dataset.getLineage().getUpstreams()) {
            upstreamLineagePatchBuilder.removeUpstream(upstream.getDataset());
          }

          log.debug("Removing FineGrainedLineage to {}", dataset.getUrn());
          for (FineGrainedLineage fineGrainedLineage :
              Objects.requireNonNull(dataset.getLineage().getFineGrainedLineages())) {
            for (Urn upstream : Objects.requireNonNull(fineGrainedLineage.getUpstreams())) {
              for (Urn downstream : Objects.requireNonNull(fineGrainedLineage.getDownstreams())) {
                upstreamLineagePatchBuilder.removeFineGrainedUpstreamField(
                    upstream,
                    StringUtils.defaultIfEmpty(
                        fineGrainedLineage.getTransformOperation(), "TRANSFORM"),
                    downstream,
                    null);
              }
            }
          }
          MetadataChangeProposal mcp = upstreamLineagePatchBuilder.build();
          log.debug(
              "upstreamLineagePatch: {}",
              mcp.getAspect().getValue().asString(Charset.defaultCharset()));
          mcps.add(mcp);
        }
      } else {
        if (!dataset.getLineage().getUpstreams().isEmpty()) {
          // Remove earlier created UpstreamLineage which most probably was created by the plugin.
          UpstreamLineage upstreamLineage = new UpstreamLineage();
          upstreamLineage.setUpstreams(new UpstreamArray());
          upstreamLineage.setFineGrainedLineages(new FineGrainedLineageArray());
          addAspectToMcps(dataset.getUrn(), DATASET_ENTITY_TYPE, upstreamLineage, mcps);
        }
      }
    }
  }

  private Pair<UrnArray, EdgeArray> processDownstreams(
      DatahubOpenlineageConfig config,
      List<MetadataChangeProposal> mcps,
      Set<String> emittedFacetAspects) {
    UrnArray outputUrnArray = new UrnArray();
    EdgeArray outputEdges = new EdgeArray();

    outSet.forEach(
        dataset -> {
          outputUrnArray.add(dataset.getUrn());
          if (config.isMaterializeDataset()) {
            try {
              mcps.add(eventFormatter.convert(materializeDataset(dataset.getUrn())));
              generateStatus(dataset.getUrn(), DATASET_ENTITY_TYPE, mcps);
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          }

          Edge edge =
              createEdge(
                  dataset.getUrn(),
                  ZonedDateTime.ofInstant(Instant.ofEpochMilli(eventTime), ZoneOffset.UTC));
          outputEdges.add(edge);

          if ((dataset.getSchemaMetadata() != null) && (config.isIncludeSchemaMetadata())) {
            addAspectToMcps(
                dataset.getUrn(), DATASET_ENTITY_TYPE, dataset.getSchemaMetadata(), mcps);
          }

          addDatasetFacetAspects(dataset, mcps, emittedFacetAspects);

          // Remove lineage which was added by older plugin that set lineage on Datasets and not on
          // DataJobs
          if (config.isRemoveLegacyLineage()) {
            deleteOldDatasetLineage(dataset, config, mcps);
          }
        });

    return Pair.of(outputUrnArray, outputEdges);
  }

  private Pair<UrnArray, EdgeArray> processUpstreams(
      DatahubOpenlineageConfig config,
      List<MetadataChangeProposal> mcps,
      Set<String> emittedFacetAspects) {
    UrnArray inputUrnArray = new UrnArray();
    EdgeArray inputEdges = new EdgeArray();

    inSet.forEach(
        dataset -> {
          inputUrnArray.add(dataset.getUrn());
          Edge edge =
              createEdge(
                  dataset.getUrn(),
                  ZonedDateTime.ofInstant(Instant.ofEpochMilli(eventTime), ZoneOffset.UTC));
          inputEdges.add(edge);

          if (config.isMaterializeDataset()) {
            try {
              mcps.add(eventFormatter.convert(materializeDataset(dataset.getUrn())));
              generateStatus(dataset.getUrn(), DATASET_ENTITY_TYPE, mcps);
            } catch (IOException e) {
              throw new RuntimeException(e);
            }
          }

          if (dataset.getSchemaMetadata() != null && config.isIncludeSchemaMetadata()) {
            addAspectToMcps(
                dataset.getUrn(), DATASET_ENTITY_TYPE, dataset.getSchemaMetadata(), mcps);
          }

          addDatasetFacetAspects(dataset, mcps, emittedFacetAspects);
        });
    return Pair.of(inputUrnArray, inputEdges);
  }

  private void generateDomainsAspect(
      Urn entityUrn, String entityType, Domains domains, List<MetadataChangeProposal> mcps) {
    // An empty domains aspect would clear domains set by other sources, so only emit a populated
    // one.
    if (domains == null || domains.getDomains().isEmpty()) {
      return;
    }
    addAspectToMcps(entityUrn, entityType, domains, mcps);
  }

  private void generateGlobalTagsAspect(
      Urn entityUrn,
      String entityType,
      GlobalTags globalTags,
      DatahubOpenlineageConfig config,
      List<MetadataChangeProposal> mcps) {
    if (globalTags != null) {
      if (config.isUsePatch() && !globalTags.getTags().isEmpty()) {
        GlobalTagsPatchBuilder globalTagsPatchBuilder = new GlobalTagsPatchBuilder().urn(entityUrn);
        for (TagAssociation tag : globalTags.getTags()) {
          globalTagsPatchBuilder.addTag(tag.getTag(), null);
        }
        mcps.add(globalTagsPatchBuilder.build());
      } else {
        addAspectToMcps(entityUrn, entityType, globalTags, mcps);
      }
    }
  }

  private void generateOwnershipAspect(
      Urn entityUrn,
      String entityType,
      Ownership ownership,
      DatahubOpenlineageConfig config,
      List<MetadataChangeProposal> mcps) {
    if (ownership != null && ownership.getOwners() != null && !ownership.getOwners().isEmpty()) {
      if (config.isUsePatch()) {
        OwnershipPatchBuilder ownershipPatchBuilder = new OwnershipPatchBuilder().urn(entityUrn);
        for (Owner owner : ownership.getOwners()) {
          addOwnerToPatch(ownershipPatchBuilder, owner);
        }
        mcps.add(ownershipPatchBuilder.build());
      } else {
        addAspectToMcps(entityUrn, entityType, ownership, mcps);
      }
    }
  }

  /**
   * The source-code link sits among links people add by hand, so it is always patched in: a
   * whole-aspect write would delete theirs on every run, whatever usePatch says.
   */
  private void generateInstitutionalMemoryPatch(
      Urn entityUrn, InstitutionalMemory memory, List<MetadataChangeProposal> mcps) {
    if (memory == null || memory.getElements() == null || memory.getElements().isEmpty()) {
      return;
    }
    InstitutionalMemoryPatchBuilder builder = new InstitutionalMemoryPatchBuilder().urn(entityUrn);
    boolean linkAdded = false;
    for (InstitutionalMemoryMetadata element : memory.getElements()) {
      String url = element.getUrl().toString();
      try {
        // The description names the branch or tag and is part of the link's key, so an add alone
        // would leave the old branch's link next to the new one.
        builder.replaceLinks(url, element.getDescription(), linkActor(element));
        linkAdded = true;
      } catch (IllegalArgumentException e) {
        // sourceCodeLocation may fall back to an ssh-style repoUrl, which links cannot store.
        log.warn("Skipping source code link '{}' for {}: {}", url, entityUrn, e.getMessage());
      }
    }
    if (linkAdded) {
      mcps.add(builder.build());
    }
  }

  private static Urn linkActor(InstitutionalMemoryMetadata element) {
    AuditStamp createStamp = element.getCreateStamp(GetMode.NULL);
    if (createStamp != null && createStamp.getActor() != null) {
      return createStamp.getActor();
    }
    return UrnUtils.getUrn(URN_LI_CORPUSER_DATAHUB);
  }

  private void generateStatus(Urn entityUrn, String entityType, List<MetadataChangeProposal> mcps) {
    Status statusInfo = new Status().setRemoved(false);
    addAspectToMcps(entityUrn, entityType, statusInfo, mcps);
  }

  /**
   * Emits the dataset aspects derived from OpenLineage dataset facets. {@code operation} and {@code
   * profile} are timeseries aspects, so repeated events append points rather than overwriting and
   * need no patch handling; tags, ownership, properties and documentation are always patched.
   */
  private void addDatasetFacetAspects(
      DatahubDataset dataset, List<MetadataChangeProposal> mcps, Set<String> emittedFacetAspects) {
    List<MetadataChangeProposal> facetMcps = new ArrayList<>();
    addDatasetFacetAspects(dataset, facetMcps);
    for (MetadataChangeProposal mcp : facetMcps) {
      // Keyed on the payload, not just the URN: the input and output side of one dataset can
      // carry different facets, and those must all be kept.
      String key =
          mcp.getEntityUrn()
              + "|"
              + mcp.getAspectName()
              + "|"
              + mcp.getChangeType()
              + "|"
              + mcp.getAspect().getValue().asString(StandardCharsets.UTF_8);
      if (emittedFacetAspects.add(key)) {
        mcps.add(mcp);
      }
    }
  }

  private void addDatasetFacetAspects(DatahubDataset dataset, List<MetadataChangeProposal> mcps) {
    // operation and profile are timeseries aspects: each event appends a point, so a full write
    // is already the correct semantic and there is nothing to clobber.
    // One MCP per point: these are timeseries aspects, so a coalesced job that saw several
    // executions of the same dataset emits each of them rather than only the last.
    for (Operation operation : dataset.getOperations()) {
      addAspectToMcps(dataset.getUrn(), DATASET_ENTITY_TYPE, operation, mcps);
    }
    for (DatasetProfile profile : dataset.getProfiles()) {
      addAspectToMcps(dataset.getUrn(), DATASET_ENTITY_TYPE, profile, mcps);
    }

    generateDatasetGlobalTagsPatch(dataset.getUrn(), dataset.getTags(), mcps);
    generateDatasetOwnershipPatch(dataset.getUrn(), dataset.getOwnership(), mcps);
    generateDatasetPropertiesAspect(dataset.getUrn(), dataset.getProperties(), mcps);
    if (dataset.getDocumentation() != null) {
      // Always a patch, for the same reason as the properties: the aspect also holds what users
      // and other sources wrote, and the patch replaces only the OpenLineage entry.
      mcps.add(
          new DocumentationPatchBuilder()
              .urn(dataset.getUrn())
              .addDocumentation(dataset.getDocumentation())
              .build());
    }
  }

  /**
   * Dataset tags are shared with the UI and every other connector, and OpenLineage only ever
   * contributes some of them, so they are always patched for the same reason as {@link
   * #generateDatasetPropertiesAspect}. Unlike the job and flow tags, which OpenLineage owns
   * outright, usePatch does not apply here.
   */
  private void generateDatasetGlobalTagsPatch(
      Urn datasetUrn, GlobalTags tags, List<MetadataChangeProposal> mcps) {
    if (tags == null || tags.getTags() == null || tags.getTags().isEmpty()) {
      return;
    }
    GlobalTagsPatchBuilder builder = new GlobalTagsPatchBuilder().urn(datasetUrn);
    for (TagAssociation tag : tags.getTags()) {
      builder.addTag(tag.getTag(), null);
    }
    mcps.add(builder.build());
  }

  /** Always a patch, for the same reason as {@link #generateDatasetGlobalTagsPatch}. */
  private void generateDatasetOwnershipPatch(
      Urn datasetUrn, Ownership ownership, List<MetadataChangeProposal> mcps) {
    if (ownership == null || ownership.getOwners() == null || ownership.getOwners().isEmpty()) {
      return;
    }
    OwnershipPatchBuilder builder = new OwnershipPatchBuilder().urn(datasetUrn);
    for (Owner owner : ownership.getOwners()) {
      addOwnerToPatch(builder, owner);
    }
    mcps.add(builder.build());
  }

  /**
   * Carries the owner's source (SERVICE, for OpenLineage owners) into the patch when it has one.
   */
  private static void addOwnerToPatch(OwnershipPatchBuilder builder, Owner owner) {
    if (owner.hasSource()) {
      builder.addOwner(owner.getOwner(), owner.getType(), owner.getTypeUrn(), owner.getSource());
    } else {
      builder.addOwner(owner.getOwner(), owner.getType(), owner.getTypeUrn());
    }
  }

  /**
   * OpenLineage only ever describes a few of a dataset's properties, so the description and each
   * custom property are set individually rather than replacing the whole aspect and dropping
   * whatever another source recorded.
   */
  private void generateDatasetPropertiesAspect(
      Urn datasetUrn, DatasetProperties properties, List<MetadataChangeProposal> mcps) {
    if (properties == null) {
      return;
    }
    // Unconditionally a patch, unlike the job-level aspects above. usePatch governs whether a
    // terminal event may replace the lineage an earlier event declared, which is a question about
    // edges; it has no analogue here. OpenLineage never carries a dataset's full property set, so a
    // whole-aspect write would clear name, qualifiedName and everything another connector recorded
    // no matter how the flag is set.
    DatasetPropertiesPatchBuilder builder = new DatasetPropertiesPatchBuilder().urn(datasetUrn);
    if (properties.getDescription() != null) {
      builder.setDescription(properties.getDescription());
    }
    if (properties.getCustomProperties() != null) {
      properties.getCustomProperties().forEach(builder::addCustomProperty);
    }
    mcps.add(builder.build());
  }

  private void addAspectToMcps(
      Urn entityUrn, String entityType, DataTemplate aspect, List<MetadataChangeProposal> mcps) {
    MetadataChangeProposalWrapper mcpw =
        MetadataChangeProposalWrapper.create(
            b -> b.entityType(entityType).entityUrn(entityUrn).upsert().aspect(aspect));
    try {
      mcps.add(eventFormatter.convert(mcpw));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void generateDataProcessInstanceRelationship(
      DatahubOpenlineageConfig config, List<MetadataChangeProposal> mcps) {
    if (dataProcessInstanceRelationships != null) {
      log.debug("Adding dataProcessInstanceRelationships to {}", jobUrn);
      if (config.isUsePatch()) {
        // Only events that carry a ParentRunFacet know the parent run, so a whole-aspect write
        // from a later event without it would drop the link.
        DataProcessInstanceRelationshipsPatchBuilder patch =
            new DataProcessInstanceRelationshipsPatchBuilder().urn(dataProcessInstanceUrn);
        boolean any = false;
        if (dataProcessInstanceRelationships.getParentTemplate() != null) {
          patch.setParentTemplate(dataProcessInstanceRelationships.getParentTemplate());
          any = true;
        }
        if (dataProcessInstanceRelationships.getParentInstance() != null) {
          patch.setParentInstance(dataProcessInstanceRelationships.getParentInstance());
          any = true;
        }
        if (dataProcessInstanceRelationships.getUpstreamInstances() != null) {
          for (Urn upstream : dataProcessInstanceRelationships.getUpstreamInstances()) {
            patch.addUpstreamInstance(upstream);
            any = true;
          }
        }
        if (any) {
          mcps.add(patch.build());
        }
        return;
      }
      try {
        mcps.add(
            eventFormatter.convert(
                MetadataChangeProposalWrapper.create(
                    b ->
                        b.entityType(DATA_PROCESS_INSTANCE_ENTITY_TYPE)
                            .entityUrn(dataProcessInstanceUrn)
                            .upsert()
                            .aspect(dataProcessInstanceRelationships))));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private void generateDataProcessInstanceRunEvent(List<MetadataChangeProposal> mcps) {
    if (dataProcessInstanceRunEvent != null) {
      log.debug("Adding dataProcessInstanceRunEvent to {}", jobUrn);
      try {
        mcps.add(
            eventFormatter.convert(
                MetadataChangeProposalWrapper.create(
                    b ->
                        b.entityType(DATA_PROCESS_INSTANCE_ENTITY_TYPE)
                            .entityUrn(dataProcessInstanceUrn)
                            .upsert()
                            .aspect(dataProcessInstanceRunEvent))));
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }
}

class DataSetComparator implements Comparator<DatahubDataset> {

  @Override
  public int compare(DatahubDataset dataset1, DatahubDataset dataset2) {
    return dataset1.urn.toString().compareTo(dataset2.getUrn().toString());
  }
}

class DataJobUrnComparator implements Comparator<DataJobUrn> {

  @Override
  public int compare(DataJobUrn urn1, DataJobUrn urn2) {
    return urn1.toString().compareTo(urn2.toString());
  }
}
