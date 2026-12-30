package com.linkedin.metadata.timeline;

import static com.linkedin.common.urn.VersionedUrnUtils.*;
import static com.linkedin.metadata.Constants.*;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.agent.AIAgentInfo;
import com.linkedin.agentskill.AgentSkillInfo;
import com.linkedin.api.ApiProperties;
import com.linkedin.application.ApplicationProperties;
import com.linkedin.chart.ChartInfo;
import com.linkedin.chart.EditableChartProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.container.ContainerProperties;
import com.linkedin.container.EditableContainerProperties;
import com.linkedin.dashboard.DashboardInfo;
import com.linkedin.dashboard.EditableDashboardProperties;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datajob.DataFlowInfo;
import com.linkedin.datajob.DataJobInfo;
import com.linkedin.datajob.EditableDataFlowProperties;
import com.linkedin.datajob.EditableDataJobProperties;
import com.linkedin.glossary.GlossaryNodeInfo;
import com.linkedin.glossary.GlossaryTermInfo;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.patch.StoredAspectJson;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.timeline.data.ChangeCategory;
import com.linkedin.metadata.timeline.data.ChangeEvent;
import com.linkedin.metadata.timeline.data.ChangeTransaction;
import com.linkedin.metadata.timeline.data.SemanticChangeType;
import com.linkedin.metadata.timeline.eventgenerator.ApplicationsChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.DataProductPropertiesChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.DatasetPropertiesChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.DeprecationChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.DocumentInfoChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.DocumentationChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.DomainPropertiesChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.EditableDatasetPropertiesChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.EditableSchemaMetadataChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.EntityChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.EntityChangeEventGeneratorFactory;
import com.linkedin.metadata.timeline.eventgenerator.GlobalTagsChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.GlossaryRelatedTermsChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.GlossaryTermsChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.InstitutionalMemoryChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.LifecycleStageChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.OwnershipChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.PropertiesDescriptionChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.PropertiesDescriptionChangeEventGenerator.TrackedField;
import com.linkedin.metadata.timeline.eventgenerator.SchemaMetadataChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.SingleDomainChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.StructuredPropertyChangeEventGenerator;
import com.linkedin.metadata.timeline.eventgenerator.VersionPropertiesChangeEventGenerator;
import com.linkedin.metric.MetricInfo;
import com.linkedin.ml.metadata.EditableMLFeatureProperties;
import com.linkedin.ml.metadata.EditableMLFeatureTableProperties;
import com.linkedin.ml.metadata.EditableMLModelGroupProperties;
import com.linkedin.ml.metadata.EditableMLModelProperties;
import com.linkedin.ml.metadata.EditableMLPrimaryKeyProperties;
import com.linkedin.ml.metadata.MLFeatureProperties;
import com.linkedin.ml.metadata.MLFeatureTableProperties;
import com.linkedin.ml.metadata.MLModelGroupProperties;
import com.linkedin.ml.metadata.MLModelProperties;
import com.linkedin.ml.metadata.MLPrimaryKeyProperties;
import com.linkedin.repository.RepositoryProperties;
import com.linkedin.semanticmodel.SemanticModelInfo;
import io.datahubproject.metadata.context.OperationContext;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import jakarta.json.JsonReader;
import jakarta.json.JsonValue;
import java.io.StringReader;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;

@Slf4j
public class TimelineServiceImpl implements TimelineService {

  private static final long DEFAULT_LOOKBACK_TIME_WINDOW_MILLIS =
      7 * 24 * 60 * 60 * 1000L; // 1 week lookback
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  static {
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    OBJECT_MAPPER
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
  }

  private static final long FIRST_TRANSACTION_ID = 0;
  private static final String IMMUTABLE_ID_REASON = "immutable identifier set at creation";
  private static final String BUILD_VALUE_COMPUTED = "computed";

  private final AspectDao _aspectDao;
  private final EntityChangeEventGeneratorFactory _entityChangeEventGeneratorFactory;
  private final EntityRegistry _entityRegistry;
  private final HashMap<String, HashMap<ChangeCategory, Set<String>>>
      entityTypeElementAspectRegistry = new HashMap<>();

  public TimelineServiceImpl(@Nonnull AspectDao aspectDao, @Nonnull EntityRegistry entityRegistry) {
    this._aspectDao = aspectDao;
    _entityRegistry = entityRegistry;

    // TODO: Simplify this structure.
    // TODO: Load up from yaml file
    // Dataset registry
    HashMap<ChangeCategory, Set<String>> datasetElementAspectRegistry = new HashMap<>();
    _entityChangeEventGeneratorFactory = new EntityChangeEventGeneratorFactory();
    String entityType = DATASET_ENTITY_NAME;
    for (ChangeCategory elementName : ChangeCategory.values()) {
      Set<String> aspects = new HashSet<>();
      switch (elementName) {
        case TAG:
          {
            aspects.add(SCHEMA_METADATA_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                SCHEMA_METADATA_ASPECT_NAME,
                new SchemaMetadataChangeEventGenerator());
            aspects.add(EDITABLE_SCHEMA_METADATA_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                EDITABLE_SCHEMA_METADATA_ASPECT_NAME,
                new EditableSchemaMetadataChangeEventGenerator());
            aspects.add(GLOBAL_TAGS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                GLOBAL_TAGS_ASPECT_NAME,
                new GlobalTagsChangeEventGenerator());
          }
          break;
        case OWNERSHIP:
          {
            aspects.add(OWNERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                OWNERSHIP_ASPECT_NAME,
                new OwnershipChangeEventGenerator());
          }
          break;
        case DOCUMENTATION:
          {
            aspects.add(INSTITUTIONAL_MEMORY_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                INSTITUTIONAL_MEMORY_ASPECT_NAME,
                new InstitutionalMemoryChangeEventGenerator());
            aspects.add(DOCUMENTATION_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                DOCUMENTATION_ASPECT_NAME,
                new DocumentationChangeEventGenerator());
            aspects.add(EDITABLE_DATASET_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                EDITABLE_DATASET_PROPERTIES_ASPECT_NAME,
                new EditableDatasetPropertiesChangeEventGenerator());
            aspects.add(DATASET_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                DATASET_PROPERTIES_ASPECT_NAME,
                new DatasetPropertiesChangeEventGenerator());
            aspects.add(EDITABLE_SCHEMA_METADATA_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                EDITABLE_SCHEMA_METADATA_ASPECT_NAME,
                new EditableSchemaMetadataChangeEventGenerator());
            aspects.add(SCHEMA_METADATA_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                SCHEMA_METADATA_ASPECT_NAME,
                new SchemaMetadataChangeEventGenerator());
          }
          break;
        case GLOSSARY_TERM:
          {
            aspects.add(GLOSSARY_TERMS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                GLOSSARY_TERMS_ASPECT_NAME,
                new GlossaryTermsChangeEventGenerator());
            aspects.add(EDITABLE_SCHEMA_METADATA_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                EDITABLE_SCHEMA_METADATA_ASPECT_NAME,
                new EditableSchemaMetadataChangeEventGenerator());
          }
          break;
        case TECHNICAL_SCHEMA:
          {
            aspects.add(SCHEMA_METADATA_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                SCHEMA_METADATA_ASPECT_NAME,
                new SchemaMetadataChangeEventGenerator());
          }
          break;
        case DOMAIN:
          {
            aspects.add(DOMAINS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                DOMAINS_ASPECT_NAME,
                new SingleDomainChangeEventGenerator());
          }
          break;
        case STRUCTURED_PROPERTY:
          {
            aspects.add(STRUCTURED_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                STRUCTURED_PROPERTIES_ASPECT_NAME,
                new StructuredPropertyChangeEventGenerator());
          }
          break;
        case APPLICATION:
          {
            aspects.add(APPLICATION_MEMBERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                APPLICATION_MEMBERSHIP_ASPECT_NAME,
                new ApplicationsChangeEventGenerator());
          }
          break;
        case VERSIONING:
          {
            aspects.add(VERSION_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                VERSION_PROPERTIES_ASPECT_NAME,
                new VersionPropertiesChangeEventGenerator());
          }
          break;
        case DEPRECATION:
          {
            aspects.add(DEPRECATION_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityType,
                elementName,
                DEPRECATION_ASPECT_NAME,
                new DeprecationChangeEventGenerator());
          }
          break;
        default:
          break;
      }
      datasetElementAspectRegistry.put(elementName, aspects);
    }

    // GlossaryTerm registry
    HashMap<ChangeCategory, Set<String>> glossaryTermElementAspectRegistry = new HashMap<>();
    String entityTypeGlossaryTerm = GLOSSARY_TERM_ENTITY_NAME;
    for (ChangeCategory elementName : ChangeCategory.values()) {
      Set<String> aspects = new HashSet<>();
      switch (elementName) {
        case OWNERSHIP:
          {
            aspects.add(OWNERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                OWNERSHIP_ASPECT_NAME,
                new OwnershipChangeEventGenerator());
          }
          break;
        case TAG:
          {
            aspects.add(GLOBAL_TAGS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                GLOBAL_TAGS_ASPECT_NAME,
                new GlobalTagsChangeEventGenerator());
          }
          break;
        case DOCUMENTATION:
          {
            aspects.add(GLOSSARY_TERM_INFO_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                GLOSSARY_TERM_INFO_ASPECT_NAME,
                new PropertiesDescriptionChangeEventGenerator<>(
                    GLOSSARY_TERM_INFO_ASPECT_NAME,
                    GlossaryTermInfo.class,
                    List.of(
                        TrackedField.text("name", "Name"),
                        TrackedField.description("definition"),
                        TrackedField.stringMap("customProperties", "Custom property"),
                        TrackedField.text("termSource", "Source"),
                        TrackedField.text("sourceRef", "Source reference"),
                        TrackedField.text("sourceUrl", "Source URL")),
                    Map.of("id", IMMUTABLE_ID_REASON, "rawSchema", "not user-facing")));
            aspects.add(INSTITUTIONAL_MEMORY_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                INSTITUTIONAL_MEMORY_ASPECT_NAME,
                new InstitutionalMemoryChangeEventGenerator());
          }
          break;
        case PARENT:
          {
            aspects.add(GLOSSARY_TERM_INFO_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                GLOSSARY_TERM_INFO_ASPECT_NAME,
                glossaryParentGenerator(GLOSSARY_TERM_INFO_ASPECT_NAME, GlossaryTermInfo.class));
          }
          break;
        case GLOSSARY_TERM:
          {
            aspects.add(GLOSSARY_RELATED_TERM_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                GLOSSARY_RELATED_TERM_ASPECT_NAME,
                new GlossaryRelatedTermsChangeEventGenerator());
          }
          break;
        case DOMAIN:
          {
            aspects.add(DOMAINS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                DOMAINS_ASPECT_NAME,
                new SingleDomainChangeEventGenerator());
          }
          break;
        case STRUCTURED_PROPERTY:
          {
            aspects.add(STRUCTURED_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                STRUCTURED_PROPERTIES_ASPECT_NAME,
                new StructuredPropertyChangeEventGenerator());
          }
          break;
        case APPLICATION:
          {
            aspects.add(APPLICATION_MEMBERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                APPLICATION_MEMBERSHIP_ASPECT_NAME,
                new ApplicationsChangeEventGenerator());
          }
          break;
        case VERSIONING:
          {
            aspects.add(VERSION_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                VERSION_PROPERTIES_ASPECT_NAME,
                new VersionPropertiesChangeEventGenerator());
          }
          break;
        case LIFECYCLE:
          {
            aspects.add(STATUS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                STATUS_ASPECT_NAME,
                new LifecycleStageChangeEventGenerator());
          }
          break;
        case DEPRECATION:
          {
            aspects.add(DEPRECATION_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeGlossaryTerm,
                elementName,
                DEPRECATION_ASPECT_NAME,
                new DeprecationChangeEventGenerator());
          }
          break;
        default:
          break;
      }
      glossaryTermElementAspectRegistry.put(elementName, aspects);
    }

    // Domain registry
    HashMap<ChangeCategory, Set<String>> domainElementAspectRegistry = new HashMap<>();
    String entityTypeDomain = DOMAIN_ENTITY_NAME;
    for (ChangeCategory elementName : ChangeCategory.values()) {
      Set<String> aspects = new HashSet<>();
      switch (elementName) {
        case OWNERSHIP:
          {
            aspects.add(OWNERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDomain,
                elementName,
                OWNERSHIP_ASPECT_NAME,
                new OwnershipChangeEventGenerator());
          }
          break;
        case DOCUMENTATION:
          {
            aspects.add(INSTITUTIONAL_MEMORY_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDomain,
                elementName,
                INSTITUTIONAL_MEMORY_ASPECT_NAME,
                new InstitutionalMemoryChangeEventGenerator());
            aspects.add(DOMAIN_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDomain,
                elementName,
                DOMAIN_PROPERTIES_ASPECT_NAME,
                new DomainPropertiesChangeEventGenerator());
          }
          break;
        case STRUCTURED_PROPERTY:
          {
            aspects.add(STRUCTURED_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDomain,
                elementName,
                STRUCTURED_PROPERTIES_ASPECT_NAME,
                new StructuredPropertyChangeEventGenerator());
          }
          break;
        case DEPRECATION:
          {
            aspects.add(DEPRECATION_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDomain,
                elementName,
                DEPRECATION_ASPECT_NAME,
                new DeprecationChangeEventGenerator());
          }
          break;
        default:
          break;
      }
      domainElementAspectRegistry.put(elementName, aspects);
    }

    // DataProduct registry
    HashMap<ChangeCategory, Set<String>> dataProductElementAspectRegistry = new HashMap<>();
    String entityTypeDataProduct = DATA_PRODUCT_ENTITY_NAME;
    for (ChangeCategory elementName : ChangeCategory.values()) {
      Set<String> aspects = new HashSet<>();
      switch (elementName) {
        case OWNERSHIP:
          {
            aspects.add(OWNERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                OWNERSHIP_ASPECT_NAME,
                new OwnershipChangeEventGenerator());
          }
          break;
        case DOCUMENTATION:
          {
            aspects.add(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
                new DataProductPropertiesChangeEventGenerator());
            aspects.add(INSTITUTIONAL_MEMORY_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                INSTITUTIONAL_MEMORY_ASPECT_NAME,
                new InstitutionalMemoryChangeEventGenerator());
          }
          break;
        case TAG:
          {
            aspects.add(GLOBAL_TAGS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                GLOBAL_TAGS_ASPECT_NAME,
                new GlobalTagsChangeEventGenerator());
          }
          break;
        case GLOSSARY_TERM:
          {
            aspects.add(GLOSSARY_TERMS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                GLOSSARY_TERMS_ASPECT_NAME,
                new GlossaryTermsChangeEventGenerator());
          }
          break;
        case DOMAIN:
          {
            aspects.add(DOMAINS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                DOMAINS_ASPECT_NAME,
                new SingleDomainChangeEventGenerator());
          }
          break;
        case STRUCTURED_PROPERTY:
          {
            aspects.add(STRUCTURED_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                STRUCTURED_PROPERTIES_ASPECT_NAME,
                new StructuredPropertyChangeEventGenerator());
          }
          break;
        case APPLICATION:
          {
            aspects.add(APPLICATION_MEMBERSHIP_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                APPLICATION_MEMBERSHIP_ASPECT_NAME,
                new ApplicationsChangeEventGenerator());
          }
          break;
        case ASSET_MEMBERSHIP:
          {
            aspects.add(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
                new DataProductPropertiesChangeEventGenerator());
          }
          break;
        case DEPRECATION:
          {
            aspects.add(DEPRECATION_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDataProduct,
                elementName,
                DEPRECATION_ASPECT_NAME,
                new DeprecationChangeEventGenerator());
          }
          break;
        default:
          break;
      }
      dataProductElementAspectRegistry.put(elementName, aspects);
    }

    // Document registry
    HashMap<ChangeCategory, Set<String>> documentElementAspectRegistry = new HashMap<>();
    String entityTypeDocument = DOCUMENT_ENTITY_NAME;
    for (ChangeCategory elementName : ChangeCategory.values()) {
      Set<String> aspects = new HashSet<>();
      switch (elementName) {
        case LIFECYCLE:
          {
            // DocumentInfo handles legacy documentInfo.status.state changes
            aspects.add(DOCUMENT_INFO_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDocument,
                elementName,
                DOCUMENT_INFO_ASPECT_NAME,
                new DocumentInfoChangeEventGenerator());
            // Status aspect handles new lifecycleStage field
            aspects.add(STATUS_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDocument,
                elementName,
                STATUS_ASPECT_NAME,
                new LifecycleStageChangeEventGenerator());
          }
          break;
        case DOCUMENTATION:
        case PARENT:
        case RELATED_ENTITIES:
          {
            aspects.add(DOCUMENT_INFO_ASPECT_NAME);
            _entityChangeEventGeneratorFactory.addGenerator(
                entityTypeDocument,
                elementName,
                DOCUMENT_INFO_ASPECT_NAME,
                new DocumentInfoChangeEventGenerator());
          }
          break;
        default:
          break;
      }
      if (elementName == ChangeCategory.DOCUMENTATION) {
        aspects.add(DOCUMENTATION_ASPECT_NAME);
        _entityChangeEventGeneratorFactory.addGenerator(
            entityTypeDocument,
            elementName,
            DOCUMENTATION_ASPECT_NAME,
            new DocumentationChangeEventGenerator());
      }
      documentElementAspectRegistry.put(elementName, aspects);
    }

    entityTypeElementAspectRegistry.put(DATASET_ENTITY_NAME, datasetElementAspectRegistry);
    entityTypeElementAspectRegistry.put(
        GLOSSARY_TERM_ENTITY_NAME, glossaryTermElementAspectRegistry);
    entityTypeElementAspectRegistry.put(DOMAIN_ENTITY_NAME, domainElementAspectRegistry);
    entityTypeElementAspectRegistry.put(DATA_PRODUCT_ENTITY_NAME, dataProductElementAspectRegistry);
    entityTypeElementAspectRegistry.put(DOCUMENT_ENTITY_NAME, documentElementAspectRegistry);

    registerCatalogEntity(
        AI_AGENT_ENTITY_NAME, Map.of(AI_AGENT_INFO_ASPECT_NAME, AIAgentInfo.class));
    registerCatalogEntity(API_ENTITY_NAME, Map.of(API_PROPERTIES_ASPECT_NAME, ApiProperties.class));
    registerCatalogEntity(
        AGENT_SKILL_ENTITY_NAME, Map.of(AGENT_SKILL_INFO_ASPECT_NAME, AgentSkillInfo.class));

    registerCatalogEntity(
        DATA_FLOW_ENTITY_NAME,
        Map.of(
            DATA_FLOW_INFO_ASPECT_NAME,
            DataFlowInfo.class,
            EDITABLE_DATA_FLOW_PROPERTIES_ASPECT_NAME,
            EditableDataFlowProperties.class));
    registerCatalogEntity(
        DATA_JOB_ENTITY_NAME,
        Map.of(
            DATA_JOB_INFO_ASPECT_NAME,
            DataJobInfo.class,
            EDITABLE_DATA_JOB_PROPERTIES_ASPECT_NAME,
            EditableDataJobProperties.class));
    registerCatalogEntity(
        CHART_ENTITY_NAME,
        Map.of(
            CHART_INFO_ASPECT_NAME,
            ChartInfo.class,
            EDITABLE_CHART_PROPERTIES_ASPECT_NAME,
            EditableChartProperties.class));
    registerCatalogEntity(
        DASHBOARD_ENTITY_NAME,
        Map.of(
            DASHBOARD_INFO_ASPECT_NAME,
            DashboardInfo.class,
            EDITABLE_DASHBOARD_PROPERTIES_ASPECT_NAME,
            EditableDashboardProperties.class));
    registerCatalogEntity(METRIC_ENTITY_NAME, Map.of(METRIC_INFO_ASPECT_NAME, MetricInfo.class));
    registerCatalogEntity(
        SEMANTIC_MODEL_ENTITY_NAME,
        Map.of(SEMANTIC_MODEL_INFO_ASPECT_NAME, SemanticModelInfo.class));
    registerCatalogEntity(
        ML_MODEL_ENTITY_NAME,
        Map.of(
            ML_MODEL_PROPERTIES_ASPECT_NAME,
            MLModelProperties.class,
            ML_MODEL_EDITABLE_PROPERTIES_ASPECT_NAME,
            EditableMLModelProperties.class));
    registerCatalogEntity(
        ML_MODEL_GROUP_ENTITY_NAME,
        Map.of(
            ML_MODEL_GROUP_PROPERTIES_ASPECT_NAME,
            MLModelGroupProperties.class,
            ML_MODEL_GROUP_EDITABLE_PROPERTIES_ASPECT_NAME,
            EditableMLModelGroupProperties.class));
    registerCatalogEntity(
        ML_FEATURE_ENTITY_NAME,
        Map.of(
            ML_FEATURE_PROPERTIES_ASPECT_NAME,
            MLFeatureProperties.class,
            ML_FEATURE_EDITABLE_PROPERTIES_ASPECT_NAME,
            EditableMLFeatureProperties.class));
    registerCatalogEntity(
        ML_FEATURE_TABLE_ENTITY_NAME,
        Map.of(
            ML_FEATURE_TABLE_PROPERTIES_ASPECT_NAME,
            MLFeatureTableProperties.class,
            ML_FEATURE_TABLE_EDITABLE_PROPERTIES_ASPECT_NAME,
            EditableMLFeatureTableProperties.class));
    registerCatalogEntity(
        ML_PRIMARY_KEY_ENTITY_NAME,
        Map.of(
            ML_PRIMARY_KEY_PROPERTIES_ASPECT_NAME,
            MLPrimaryKeyProperties.class,
            ML_PRIMARY_KEY_EDITABLE_PROPERTIES_ASPECT_NAME,
            EditableMLPrimaryKeyProperties.class));
    registerCatalogEntity(
        CONTAINER_ENTITY_NAME,
        Map.of(
            CONTAINER_PROPERTIES_ASPECT_NAME,
            ContainerProperties.class,
            CONTAINER_EDITABLE_PROPERTIES_ASPECT_NAME,
            EditableContainerProperties.class));
    registerCatalogEntity(GLOSSARY_NODE_ENTITY_NAME, Map.of());
    registerAspectGenerator(
        GLOSSARY_NODE_ENTITY_NAME,
        ChangeCategory.DOCUMENTATION,
        GLOSSARY_NODE_INFO_ASPECT_NAME,
        new PropertiesDescriptionChangeEventGenerator<>(
            GLOSSARY_NODE_INFO_ASPECT_NAME,
            GlossaryNodeInfo.class,
            List.of(
                TrackedField.text("name", "Name"),
                TrackedField.description("definition"),
                TrackedField.stringMap("customProperties", "Custom property")),
            Map.of("id", IMMUTABLE_ID_REASON)));
    registerAspectGenerator(
        GLOSSARY_NODE_ENTITY_NAME,
        ChangeCategory.PARENT,
        GLOSSARY_NODE_INFO_ASPECT_NAME,
        glossaryParentGenerator(GLOSSARY_NODE_INFO_ASPECT_NAME, GlossaryNodeInfo.class));
    registerCatalogEntity(
        APPLICATION_ENTITY_NAME,
        Map.of(APPLICATION_PROPERTIES_ASPECT_NAME, ApplicationProperties.class));
    registerCatalogEntity(
        REPOSITORY_ENTITY_NAME,
        Map.of(REPOSITORY_PROPERTIES_ASPECT_NAME, RepositoryProperties.class));
  }

  /**
   * Registers a catalog entity (pipelines, charts, ML assets, containers, ...) with the standard
   * catalog categories plus a single domain, application membership, structured properties and
   * version milestones. {@code descriptionAspects} maps each aspect whose top-level {@code
   * description} field feeds DOCUMENTATION (typically the ingested info aspect and the UI-editable
   * properties aspect) to its record class. Categories whose aspect the entity does not carry are
   * harmless: no rows ever exist for them. Without a registration getTimeline throws
   * UnsupportedOperationException for the entity's urns regardless of stored history.
   */
  private void registerCatalogEntity(
      final String entityType,
      final Map<String, Class<? extends RecordTemplate>> descriptionAspects) {
    final HashMap<ChangeCategory, Set<String>> registry =
        buildAgentFamilyTimelineRegistry(entityType);
    registry.computeIfAbsent(ChangeCategory.DOMAIN, k -> new HashSet<>()).add(DOMAINS_ASPECT_NAME);
    _entityChangeEventGeneratorFactory.addGenerator(
        entityType,
        ChangeCategory.DOMAIN,
        DOMAINS_ASPECT_NAME,
        new SingleDomainChangeEventGenerator());
    registry
        .computeIfAbsent(ChangeCategory.APPLICATION, k -> new HashSet<>())
        .add(APPLICATION_MEMBERSHIP_ASPECT_NAME);
    _entityChangeEventGeneratorFactory.addGenerator(
        entityType,
        ChangeCategory.APPLICATION,
        APPLICATION_MEMBERSHIP_ASPECT_NAME,
        new ApplicationsChangeEventGenerator());
    registry
        .computeIfAbsent(ChangeCategory.STRUCTURED_PROPERTY, k -> new HashSet<>())
        .add(STRUCTURED_PROPERTIES_ASPECT_NAME);
    _entityChangeEventGeneratorFactory.addGenerator(
        entityType,
        ChangeCategory.STRUCTURED_PROPERTY,
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        new StructuredPropertyChangeEventGenerator());
    registry
        .computeIfAbsent(ChangeCategory.VERSIONING, k -> new HashSet<>())
        .add(VERSION_PROPERTIES_ASPECT_NAME);
    _entityChangeEventGeneratorFactory.addGenerator(
        entityType,
        ChangeCategory.VERSIONING,
        VERSION_PROPERTIES_ASPECT_NAME,
        new VersionPropertiesChangeEventGenerator());
    entityTypeElementAspectRegistry.put(entityType, registry);
    descriptionAspects.forEach(
        (aspectName, aspectClass) ->
            registerDescriptionAspect(entityType, aspectName, aspectClass, "description"));
  }

  /**
   * Watches one top-level string field of an already-registered entity's aspect for DOCUMENTATION.
   */
  private void registerDescriptionAspect(
      final String entityType,
      final String aspectName,
      final Class<? extends RecordTemplate> aspectClass,
      final String fieldName) {
    registerAspectGenerator(
        entityType,
        ChangeCategory.DOCUMENTATION,
        aspectName,
        new PropertiesDescriptionChangeEventGenerator<>(
            aspectName, aspectClass, List.of(TrackedField.description(fieldName)), Map.of()));
  }

  /** Adds {@code aspectName} to an already-registered entity's category and its generator. */
  private void registerAspectGenerator(
      final String entityType,
      final ChangeCategory category,
      final String aspectName,
      final EntityChangeEventGenerator<?> generator) {
    entityTypeElementAspectRegistry
        .get(entityType)
        .computeIfAbsent(category, k -> new HashSet<>())
        .add(aspectName);
    _entityChangeEventGeneratorFactory.addGenerator(entityType, category, aspectName, generator);
  }

  private static <T extends RecordTemplate>
      PropertiesDescriptionChangeEventGenerator<T> glossaryParentGenerator(
          final String aspectName, final Class<T> aspectClass) {
    return new PropertiesDescriptionChangeEventGenerator<>(
        aspectName, aspectClass, List.of(TrackedField.parent("parentNode")), Map.of());
  }

  @VisibleForTesting
  public Map<String, Map<ChangeCategory, Set<String>>> getCategoryAspectsByEntityType() {
    return Collections.unmodifiableMap(entityTypeElementAspectRegistry);
  }

  @VisibleForTesting
  public EntityChangeEventGenerator<?> getTimelineGenerator(
      final String entityType, final ChangeCategory category, final String aspectName) {
    return _entityChangeEventGeneratorFactory.getGenerator(entityType, category, aspectName);
  }

  private HashMap<ChangeCategory, Set<String>> buildAgentFamilyTimelineRegistry(
      final String entityType) {
    final HashMap<ChangeCategory, Set<String>> registry = new HashMap<>();
    for (ChangeCategory category : ChangeCategory.values()) {
      final Set<String> aspects = new HashSet<>();
      switch (category) {
        case OWNERSHIP:
          aspects.add(OWNERSHIP_ASPECT_NAME);
          _entityChangeEventGeneratorFactory.addGenerator(
              entityType, category, OWNERSHIP_ASPECT_NAME, new OwnershipChangeEventGenerator());
          break;
        case DOCUMENTATION:
          aspects.add(INSTITUTIONAL_MEMORY_ASPECT_NAME);
          _entityChangeEventGeneratorFactory.addGenerator(
              entityType,
              category,
              INSTITUTIONAL_MEMORY_ASPECT_NAME,
              new InstitutionalMemoryChangeEventGenerator());
          aspects.add(DOCUMENTATION_ASPECT_NAME);
          _entityChangeEventGeneratorFactory.addGenerator(
              entityType,
              category,
              DOCUMENTATION_ASPECT_NAME,
              new DocumentationChangeEventGenerator());
          break;
        case TAG:
          aspects.add(GLOBAL_TAGS_ASPECT_NAME);
          _entityChangeEventGeneratorFactory.addGenerator(
              entityType, category, GLOBAL_TAGS_ASPECT_NAME, new GlobalTagsChangeEventGenerator());
          break;
        case GLOSSARY_TERM:
          aspects.add(GLOSSARY_TERMS_ASPECT_NAME);
          _entityChangeEventGeneratorFactory.addGenerator(
              entityType,
              category,
              GLOSSARY_TERMS_ASPECT_NAME,
              new GlossaryTermsChangeEventGenerator());
          break;
        case DEPRECATION:
          aspects.add(DEPRECATION_ASPECT_NAME);
          _entityChangeEventGeneratorFactory.addGenerator(
              entityType, category, DEPRECATION_ASPECT_NAME, new DeprecationChangeEventGenerator());
          break;
        default:
          break;
      }
      if (!aspects.isEmpty()) {
        registry.put(category, aspects);
      }
    }
    return registry;
  }

  Set<String> getAspectsFromElements(String entityType, Set<ChangeCategory> elementNames) {
    if (this.entityTypeElementAspectRegistry.containsKey(entityType)) {
      // Not every entity registers every category; an unregistered category simply contributes no
      // aspects rather than failing the whole timeline request.
      return elementNames.stream()
          .map(x -> entityTypeElementAspectRegistry.get(entityType).getOrDefault(x, Set.of()))
          .flatMap(Collection::stream)
          .collect(Collectors.toSet());
    } else {
      throw new UnsupportedOperationException("Entity Type " + entityType + " not supported");
    }
  }

  @Nonnull
  @Override
  public List<ChangeTransaction> getTimeline(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Set<ChangeCategory> elementNames,
      long startTimeMillis,
      long endTimeMillis,
      String startVersionStamp,
      String endVersionStamp,
      boolean rawDiffRequested) {

    Set<String> aspectNames = getAspectsFromElements(urn.getEntityType(), elementNames);

    // TODO: Add more logic for defaults
    if (startVersionStamp != null && startTimeMillis != 0) {
      throw new IllegalArgumentException(
          "Cannot specify both VersionStamp start and timestamp start");
    }

    if (endTimeMillis == 0) {
      endTimeMillis = System.currentTimeMillis();
    }
    if (startTimeMillis == -1) {
      startTimeMillis = endTimeMillis - DEFAULT_LOOKBACK_TIME_WINDOW_MILLIS;
    }

    // Pull full list of aspects for entity and filter timeseries aspects for range
    // query
    EntitySpec entitySpec = _entityRegistry.getEntitySpec(urn.getEntityType());
    List<AspectSpec> aspectSpecs = entitySpec.getAspectSpecs();
    Set<String> fullAspectNames =
        aspectSpecs.stream()
            .filter(aspectSpec -> !aspectSpec.isTimeseries())
            .map(AspectSpec::getName)
            .collect(Collectors.toSet());
    List<EntityAspect> aspectsInRange =
        this._aspectDao.getAspectsInRange(
            opContext, urn, fullAspectNames, startTimeMillis, endTimeMillis);

    return processAspectTimeline(
        opContext,
        urn,
        elementNames,
        aspectNames,
        fullAspectNames,
        aspectsInRange,
        rawDiffRequested);
  }

  /**
   * Simplified timeline query that delegates to the time-range overload with a full time window
   * (startTime=0, endTime=0 which resolves to epoch → now) and caps the result to {@code
   * maxChangeTransactions}. DataHub's retention policy already limits each (urn, aspect) pair to a
   * small number of versions (default 20), so the result set is inherently bounded without needing
   * a SQL LIMIT clause.
   */
  @Nonnull
  @Override
  public List<ChangeTransaction> getTimeline(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Set<ChangeCategory> elementNames,
      int maxChangeTransactions,
      boolean rawDiffRequested) {

    List<ChangeTransaction> allTransactions =
        getTimeline(opContext, urn, elementNames, 0, 0, null, null, rawDiffRequested);

    if (maxChangeTransactions > 0 && allTransactions.size() > maxChangeTransactions) {
      return allTransactions.subList(
          allTransactions.size() - maxChangeTransactions, allTransactions.size());
    }
    return allTransactions;
  }

  /**
   * Fetches and merges timelines for multiple URNs into one unified, oldest-first stream.
   *
   * <p>The caller (typically {@code GetTimelineResolver}) is responsible for discovering the
   * sibling version URNs via the EntityClient / versionsSearch, then passes the full list here.
   * This method is purely a merge layer — each URN is queried independently. Per-URN failures are
   * counted and reported on the result so the caller can surface a "view may be partial" warning;
   * they do not abort the merge.
   *
   * <p>Transactions are sorted by {@code timestampMillis} with the actor as a stable secondary key
   * ({@link ChangeTransaction} does not carry the originating entity URN). This keeps ordering
   * deterministic when sibling versions are edited close together; transactions with the same
   * timestamp and actor retain their relative fetch order via the stable sort.
   */
  @Nonnull
  @Override
  public TimelineFetchResult getTimelineForUrns(
      @Nonnull final OperationContext opContext,
      @Nonnull final List<Urn> urns,
      @Nonnull final Set<ChangeCategory> elements,
      boolean rawDiffRequested) {

    List<ChangeTransaction> merged = new ArrayList<>();
    int skipped = 0;
    for (Urn u : urns) {
      try {
        merged.addAll(
            getTimeline(opContext, u, elements, DEFAULT_MAX_CHANGE_TRANSACTIONS, rawDiffRequested));
      } catch (Exception e) {
        log.warn("Failed to fetch timeline for {}, skipping: {}", u, e.getMessage());
        skipped++;
      }
    }
    merged.sort(
        Comparator.comparingLong(ChangeTransaction::getTimestamp)
            .thenComparing(ChangeTransaction::getActor, Comparator.nullsLast(String::compareTo)));
    return TimelineFetchResult.builder().transactions(merged).skippedUrnCount(skipped).build();
  }

  private List<ChangeTransaction> processAspectTimeline(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Set<ChangeCategory> elementNames,
      @Nonnull final Set<String> aspectNames,
      @Nonnull final Set<String> fullAspectNames,
      @Nonnull final List<EntityAspect> fetchedAspects,
      boolean rawDiffRequested) {

    Map<String, TreeSet<EntityAspect>> aspectRowSetMap =
        constructAspectRowSetMap(opContext, urn, fullAspectNames, fetchedAspects);

    Map<Long, SortedMap<String, Long>> timestampVersionCache =
        constructTimestampVersionCache(aspectRowSetMap);

    SortedMap<Long, List<ChangeTransaction>> semanticDiffs =
        aspectRowSetMap.entrySet().stream()
            .filter(entry -> aspectNames.contains(entry.getKey()))
            .map(Map.Entry::getValue)
            .map(value -> computeDiffs(value, urn.getEntityType(), elementNames, rawDiffRequested))
            .collect(
                TreeMap::new,
                this::combineComputedDiffsPerTransactionId,
                this::combineComputedDiffsPerTransactionId);

    assignSemanticVersions(semanticDiffs);
    List<ChangeTransaction> changeTransactions =
        semanticDiffs.values().stream()
            .collect(ArrayList::new, ArrayList::addAll, ArrayList::addAll);
    List<ChangeTransaction> combinedChangeTransactions =
        combineTransactionsByTimestamp(changeTransactions, timestampVersionCache);
    combinedChangeTransactions.sort(Comparator.comparing(ChangeTransaction::getTimestamp));

    return combinedChangeTransactions;
  }

  /**
   * Constructs a map from aspect name to a sorted set of DB aspects by created timestamp. Set
   * includes all aspects relevant to an entity and does a lookback by 1 for all aspects, creating
   * sentinel values for when the oldest aspect possible has been retrieved or no value exists in
   * the DB for an aspect
   *
   * @param opContext operation context for database operations
   * @param urn urn of the entity
   * @param fullAspectNames full list of aspects relevant to the entity
   * @param aspectsInRange aspects returned by the range query by timestampm
   * @return map constructed as described
   */
  private Map<String, TreeSet<EntityAspect>> constructAspectRowSetMap(
      @Nonnull OperationContext opContext,
      Urn urn,
      Set<String> fullAspectNames,
      List<EntityAspect> aspectsInRange) {
    Map<String, TreeSet<EntityAspect>> aspectRowSetMap = new HashMap<>();
    fullAspectNames.forEach(
        aspectName ->
            aspectRowSetMap.put(
                aspectName, new TreeSet<>(Comparator.comparing(EntityAspect::getCreatedOn))));
    aspectsInRange.forEach(
        row -> {
          TreeSet<EntityAspect> rowList = aspectRowSetMap.get(row.getAspect());
          rowList.add(row);
        });

    // we need to pull previous versions of these aspects that are currently at a 0
    Map<String, Long> nextVersions =
        _aspectDao
            .getNextVersions(opContext, Map.of(urn.toString(), fullAspectNames), false)
            .get(urn.toString());

    Map<String, EntityAspectIdentifier> previousVersionKeys = new HashMap<>();
    for (Map.Entry<String, TreeSet<EntityAspect>> aspectMinVersion : aspectRowSetMap.entrySet()) {
      TreeSet<EntityAspect> aspectSet = aspectMinVersion.getValue();

      EntityAspect oldestAspect = null;
      if (!aspectSet.isEmpty()) {
        oldestAspect = aspectMinVersion.getValue().first();
      }
      Long nextVersion = nextVersions.get(aspectMinVersion.getKey());
      // Fill out sentinel value if the oldest value possible has been retrieved, else
      // get previous version prior to time range
      if (oldestAspect != null && isOldestPossible(oldestAspect, nextVersion)) {
        aspectMinVersion.getValue().add(createSentinel(aspectMinVersion.getKey()));
      } else {
        // get the next version
        long versionToGet = 0;
        if (oldestAspect != null) {
          versionToGet =
              (oldestAspect.getVersion() == 0L) ? nextVersion - 1 : oldestAspect.getVersion() - 1;
        }
        previousVersionKeys.put(
            aspectMinVersion.getKey(),
            new EntityAspectIdentifier(urn.toString(), aspectMinVersion.getKey(), versionToGet));
      }
    }

    // Fetch every lookback row in one query rather than one round trip per aspect
    final Map<EntityAspectIdentifier, EntityAspect> previousVersions =
        _aspectDao.batchGet(opContext, new HashSet<>(previousVersionKeys.values()), false);
    previousVersionKeys.forEach(
        (aspectName, key) -> {
          EntityAspect row = previousVersions.get(key);
          aspectRowSetMap.get(aspectName).add(row != null ? row : createSentinel(aspectName));
        });
    return aspectRowSetMap;
  }

  private boolean isOldestPossible(EntityAspect oldestAspect, long nextVersion) {
    return (((oldestAspect.getVersion() == 0L) && (nextVersion == 1L))
        || (oldestAspect.getVersion() == 1L));
  }

  private MissingEntityAspect createSentinel(String aspectName) {
    MissingEntityAspect sentinel = new MissingEntityAspect();
    sentinel.setAspect(aspectName);
    sentinel.setCreatedOn(new Timestamp(0L));
    sentinel.setVersion(-1);
    return sentinel;
  }

  /**
   * Constructs a map from timestamp to a sorted map of aspect name -> version for use in
   * constructing the version stamp
   *
   * @param aspectRowSetMap map constructed as described in {@link
   *     TimelineServiceImpl#constructAspectRowSetMap}
   * @return map as described
   */
  private Map<Long, SortedMap<String, Long>> constructTimestampVersionCache(
      Map<String, TreeSet<EntityAspect>> aspectRowSetMap) {
    Set<EntityAspect> aspects =
        aspectRowSetMap.values().stream()
            .flatMap(TreeSet::stream)
            .filter(aspect -> aspect.getVersion() != -1L)
            .collect(Collectors.toSet());
    Map<Long, SortedMap<String, Long>> timestampVersionCache = new HashMap<>();
    for (EntityAspect aspect : aspects) {
      if (timestampVersionCache.containsKey(aspect.getCreatedOn().getTime())) {
        continue;
      }
      SortedMap<String, Long> versionStampMap = new TreeMap<>(Comparator.naturalOrder());
      for (TreeSet<EntityAspect> aspectSet : aspectRowSetMap.values()) {
        EntityAspect maybeMatch = null;
        for (EntityAspect aspect2 : aspectSet) {
          if (aspect2 instanceof MissingEntityAspect) {
            continue;
          }
          if (aspect.getCreatedOn().getTime() < aspect2.getCreatedOn().getTime()) {
            // Can't match a higher timestamp, fall back to maybeMatch or empty
            break;
          }
          if (aspect.getCreatedOn().getTime() == aspect2.getCreatedOn().getTime()) {
            versionStampMap.put(aspect2.getAspect(), aspect2.getVersion());
            maybeMatch = null;
            break;
          } else {
            maybeMatch = aspect2;
          }
        }
        if (maybeMatch != null) {
          versionStampMap.put(maybeMatch.getAspect(), maybeMatch.getVersion());
        }
      }
      timestampVersionCache.put(aspect.getCreatedOn().getTime(), versionStampMap);
    }
    return timestampVersionCache;
  }

  private SortedMap<Long, List<ChangeTransaction>> computeDiffs(
      TreeSet<EntityAspect> aspectTimeline,
      String entityType,
      Set<ChangeCategory> elementNames,
      boolean rawDiffsRequested) {
    EntityAspect previousValue = null;
    SortedMap<Long, List<ChangeTransaction>> changeTransactionsMap = new TreeMap<>();
    long transactionId;
    for (EntityAspect currentValue : aspectTimeline) {
      transactionId = currentValue.getCreatedOn().getTime();
      if (previousValue != null) {
        // we skip the first element and only compare once we have two in hand
        changeTransactionsMap.put(
            transactionId,
            computeDiff(previousValue, currentValue, entityType, elementNames, rawDiffsRequested));
      }
      previousValue = currentValue;
    }
    return changeTransactionsMap;
  }

  private List<ChangeTransaction> computeDiff(
      @Nonnull EntityAspect previousValue,
      @Nonnull EntityAspect currentValue,
      String entityType,
      Set<ChangeCategory> elementNames,
      boolean rawDiffsRequested) {
    String aspectName = currentValue.getAspect();

    List<ChangeTransaction> semanticChangeTransactions = new ArrayList<>();
    JsonPatch rawDiff = getRawDiff(previousValue, currentValue);
    for (ChangeCategory element : elementNames) {
      EntityChangeEventGenerator entityChangeEventGenerator;
      entityChangeEventGenerator =
          _entityChangeEventGeneratorFactory.getGenerator(entityType, element, aspectName);
      if (entityChangeEventGenerator != null) {
        try {
          ChangeTransaction changeTransaction =
              entityChangeEventGenerator.getSemanticDiff(
                  previousValue, currentValue, element, rawDiff, rawDiffsRequested);
          if (CollectionUtils.isNotEmpty(changeTransaction.getChangeEvents())) {
            semanticChangeTransactions.add(changeTransaction);
          }
        } catch (Exception e) {
          log.error(
              "Failed to compute semantic diff for entity={}, aspect={}, element={}",
              currentValue.getUrn(),
              aspectName,
              element,
              e);
          semanticChangeTransactions.add(
              ChangeTransaction.builder()
                  .semVerChange(SemanticChangeType.EXCEPTIONAL)
                  .changeEvents(
                      Collections.singletonList(
                          ChangeEvent.builder()
                              .description(
                                  String.format("%s:%s", e.getClass().getName(), e.getMessage()))
                              .build()))
                  .build());
        }
      }
    }
    return semanticChangeTransactions;
  }

  private JsonPatch getRawDiff(EntityAspect previousValue, EntityAspect currentValue) {
    JsonValue prevNode = Json.createReader(new StringReader("{}")).readValue();
    if (previousValue.getVersion() != -1) {
      prevNode = readStoredValue(previousValue.getMetadata());
    }
    JsonValue currNode = readStoredValue(currentValue.getMetadata());
    return Json.createDiff(prevNode.asJsonObject(), currNode.asJsonObject());
  }

  private static JsonValue readStoredValue(String json) {
    try (JsonReader reader = StoredAspectJson.createReader(json)) {
      return reader.readValue();
    }
  }

  private void combineComputedDiffsPerTransactionId(
      @Nonnull SortedMap<Long, List<ChangeTransaction>> semanticDiffs,
      @Nonnull SortedMap<Long, List<ChangeTransaction>> computedDiffs) {
    for (Map.Entry<Long, List<ChangeTransaction>> entry : computedDiffs.entrySet()) {
      if (!semanticDiffs.containsKey(entry.getKey())) {
        semanticDiffs.put(entry.getKey(), entry.getValue());
      } else {
        List<ChangeTransaction> transactions = semanticDiffs.get(entry.getKey());
        transactions.addAll(entry.getValue());
        semanticDiffs.put(entry.getKey(), transactions);
      }
    }
  }

  private void assignSemanticVersions(
      SortedMap<Long, List<ChangeTransaction>> changeTransactionsMap) {
    SemanticVersion curGroupVersion = null;
    long transactionId = FIRST_TRANSACTION_ID - 1;
    for (Map.Entry<Long, List<ChangeTransaction>> entry : changeTransactionsMap.entrySet()) {
      if (transactionId >= entry.getKey()) {
        throw new IllegalArgumentException(
            String.format(
                "transactionId should be < previous. %s >= %s", transactionId, entry.getKey()));
      }
      transactionId = entry.getKey();
      SemanticChangeType highestChangeInGroup = SemanticChangeType.NONE;
      ChangeTransaction highestChangeTransaction =
          entry.getValue().stream()
              .max(Comparator.comparing(ChangeTransaction::getSemVerChange))
              .orElse(null);
      if (highestChangeTransaction != null) {
        highestChangeInGroup = highestChangeTransaction.getSemVerChange();
      }
      curGroupVersion = getGroupSemanticVersion(highestChangeInGroup, curGroupVersion);
      for (ChangeTransaction t : entry.getValue()) {
        t.setSemanticVersion(curGroupVersion.toString());
      }
    }
  }

  private SemanticVersion getGroupSemanticVersion(
      SemanticChangeType highestChangeInGroup, SemanticVersion previousVersion) {
    if (previousVersion == null) {
      // Start with all 0s if there is no previous version.
      return SemanticVersion.builder()
          .majorVersion(0)
          .minorVersion(0)
          .patchVersion(0)
          .qualifier(BUILD_VALUE_COMPUTED)
          .build();
    }
    // Evaluate the version for this group based on previous version and the
    // hightest semantic change type in the group.
    if (highestChangeInGroup == SemanticChangeType.MAJOR) {
      // Bump up major, reset all lower to 0s.
      return SemanticVersion.builder()
          .majorVersion(previousVersion.getMajorVersion() + 1)
          .minorVersion(0)
          .patchVersion(0)
          .qualifier(BUILD_VALUE_COMPUTED)
          .build();
    } else if (highestChangeInGroup == SemanticChangeType.MINOR) {
      // Bump up minor, reset all lower to 0s.
      return SemanticVersion.builder()
          .majorVersion(previousVersion.getMajorVersion())
          .minorVersion(previousVersion.getMinorVersion() + 1)
          .patchVersion(0)
          .qualifier(BUILD_VALUE_COMPUTED)
          .build();
    } else if (highestChangeInGroup == SemanticChangeType.PATCH) {
      // Bump up patch.
      return SemanticVersion.builder()
          .majorVersion(previousVersion.getMajorVersion())
          .minorVersion(previousVersion.getMinorVersion())
          .patchVersion(previousVersion.getPatchVersion() + 1)
          .qualifier(BUILD_VALUE_COMPUTED)
          .build();
    }
    return previousVersion;
  }

  private List<ChangeTransaction> combineTransactionsByTimestamp(
      List<ChangeTransaction> changeTransactions,
      Map<Long, SortedMap<String, Long>> timestampVersionCache) {
    Map<Long, List<ChangeTransaction>> transactionsByTimestamp =
        changeTransactions.stream().collect(Collectors.groupingBy(ChangeTransaction::getTimestamp));
    List<ChangeTransaction> combinedChangeTransactions = new ArrayList<>();
    for (List<ChangeTransaction> transactionList : transactionsByTimestamp.values()) {
      if (!transactionList.isEmpty()) {
        ChangeTransaction result = transactionList.get(0);
        SemanticChangeType maxSemanticChangeType = result.getSemVerChange();
        String maxSemVer = result.getSemVer();
        // Copy into a mutable list; some generators return unmodifiable lists
        List<ChangeEvent> mergedEvents = new ArrayList<>(result.getChangeEvents());
        for (int i = 1; i < transactionList.size(); i++) {
          ChangeTransaction element = transactionList.get(i);
          mergedEvents.addAll(element.getChangeEvents());
          maxSemanticChangeType =
              maxSemanticChangeType.compareTo(element.getSemVerChange()) >= 0
                  ? maxSemanticChangeType
                  : element.getSemVerChange();
          maxSemVer =
              maxSemVer.compareTo(element.getSemVer()) >= 0 ? maxSemVer : element.getSemVer();
        }
        result.setChangeEvents(mergedEvents);
        result.setSemVerChange(maxSemanticChangeType);
        result.setSemanticVersion(maxSemVer);
        SortedMap<String, Long> versionStampMap = timestampVersionCache.get(result.getTimestamp());
        result.setVersionStamp(
            versionStampMap != null ? constructVersionStamp(versionStampMap) : "");
        combinedChangeTransactions.add(result);
      }
    }
    return combinedChangeTransactions;
  }
}
