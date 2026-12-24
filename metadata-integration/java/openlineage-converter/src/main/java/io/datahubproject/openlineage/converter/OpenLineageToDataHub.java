package io.datahubproject.openlineage.converter;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.DataPlatformInstance;
import com.linkedin.common.DocumentationAssociation;
import com.linkedin.common.Edge;
import com.linkedin.common.FabricType;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.InstitutionalMemoryMetadataArray;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Operation;
import com.linkedin.common.OperationType;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipSource;
import com.linkedin.common.OwnershipSourceType;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.TimeStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.DataFlowUrn;
import com.linkedin.common.urn.DataJobUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.TupleKey;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datajob.DataFlowInfo;
import com.linkedin.datajob.DataJobInfo;
import com.linkedin.dataprocess.DataProcessInstanceProperties;
import com.linkedin.dataprocess.DataProcessInstanceRelationships;
import com.linkedin.dataprocess.DataProcessInstanceRunEvent;
import com.linkedin.dataprocess.DataProcessInstanceRunResult;
import com.linkedin.dataprocess.DataProcessRunStatus;
import com.linkedin.dataprocess.RunResultType;
import com.linkedin.dataset.DatasetFieldProfile;
import com.linkedin.dataset.DatasetFieldProfileArray;
import com.linkedin.dataset.DatasetLineageType;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.FineGrainedLineage;
import com.linkedin.dataset.FineGrainedLineageArray;
import com.linkedin.dataset.FineGrainedLineageDownstreamType;
import com.linkedin.dataset.FineGrainedLineageUpstreamType;
import com.linkedin.dataset.Upstream;
import com.linkedin.dataset.UpstreamArray;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.domain.Domains;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.schema.ArrayType;
import com.linkedin.schema.BooleanType;
import com.linkedin.schema.BytesType;
import com.linkedin.schema.DateType;
import com.linkedin.schema.EnumType;
import com.linkedin.schema.MapType;
import com.linkedin.schema.MySqlDDL;
import com.linkedin.schema.NullType;
import com.linkedin.schema.NumberType;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.schema.TimeType;
import com.linkedin.schema.UnionType;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.dataset.ConnectionInstanceDetail;
import io.datahubproject.openlineage.dataset.DatahubDataset;
import io.datahubproject.openlineage.dataset.DatahubJob;
import io.datahubproject.openlineage.dataset.HdfsPathDataset;
import io.datahubproject.openlineage.dataset.HdfsPlatform;
import io.datahubproject.openlineage.dataset.PathSpec;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openlineage.registry.PlatformInstanceResolution;
import io.datahubproject.openlineage.utils.DatahubUtils;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClientUtils;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

@Slf4j
public class OpenLineageToDataHub {

  // Constants
  public static final String FILE_NAMESPACE = "file";
  public static final String SCHEME_SEPARATOR = "://";
  public static final String URN_LI_CORPUSER = "urn:li:corpuser:";
  public static final String URN_LI_CORPUSER_DATAHUB = URN_LI_CORPUSER + "datahub";
  public static final String URN_LI_DATA_PROCESS_INSTANCE = "urn:li:dataProcessInstance:";

  // Custom property keys
  public static final String PROCESSING_ENGINE_KEY = "processingEngine";
  public static final String PROCESSING_ENGINE_VERSION_KEY = "processingEngineVersion";
  public static final String OPENLINEAGE_ADAPTER_VERSION_KEY = "openlineageAdapterVersion";
  public static final String JOB_ID_KEY = "jobId";
  public static final String JOB_DESCRIPTION_KEY = "jobDescription";
  public static final String JOB_GROUP_KEY = "jobGroup";
  public static final String JOB_CALL_SITE_KEY = "jobCallSite";
  public static final String SPARK_VERSION_KEY = "spark-version";
  public static final String OPENLINEAGE_SPARK_VERSION_KEY = "openlineage-spark-version";
  public static final String SPARK_LOGICAL_PLAN_KEY = "spark.logicalPlan";
  public static final String NOMINAL_START_TIME_KEY = "nominalStartTime";
  public static final String NOMINAL_END_TIME_KEY = "nominalEndTime";
  public static final String EXTERNAL_QUERY_ID_KEY = "externalQueryId";
  public static final String EXTERNAL_QUERY_SOURCE_KEY = "externalQuerySource";
  public static final String EXTRACTION_ERROR_TOTAL_TASKS_KEY = "extractionErrorTotalTasks";
  public static final String EXTRACTION_ERROR_FAILED_TASKS_KEY = "extractionErrorFailedTasks";
  public static final String EXTRACTION_ERROR_MESSAGES_KEY = "extractionErrorMessages";
  public static final String JOB_PROCESSING_TYPE_KEY = "processingType";
  public static final String JOB_INTEGRATION_KEY = "integration";
  public static final String JOB_TYPE_KEY = "jobType";
  public static final String STORAGE_LAYER_KEY = "storageLayer";
  public static final String FILE_FORMAT_KEY = "fileFormat";
  public static final String DATASET_TYPE_KEY = "datasetType";
  public static final String DATASET_SUB_TYPE_KEY = "datasetSubType";
  public static final String DATASET_VERSION_KEY = "datasetVersion";

  /**
   * Attribution source of the documentation entries this converter writes. The documentation aspect
   * keeps one entry per source, so each run replaces its own entry and leaves a connector's or a
   * user's alone.
   */
  public static final String OPENLINEAGE_DOCUMENTATION_SOURCE = "urn:li:dataPlatform:openlineage";

  public static final String LIFECYCLE_STATE_CHANGE_KEY = "lifecycleStateChange";
  // Extraction-error messages are producer-supplied and unbounded; cap the joined string so one
  // bad run cannot write a multi-megabyte aspect.
  private static final int EXTRACTION_ERROR_MESSAGE_CAP = 4096;

  // SQL patterns
  public static final String MERGE_INTO_COMMAND_PATTERN = "execute_merge_into_command_edge";
  public static final String MERGE_INTO_SQL_PATTERN = "MERGE INTO";
  public static final String TABLE_PREFIX = "table/";
  // Matches an OpenLineage Glue namespace (with or without the "arn:" prefix), capturing region
  // (group 1) and account (group 2) from arn:aws:glue:{region}:{account}. Both are needed to
  // identify the catalog — account alone isn't unique across regions. Any AWS partition (aws,
  // aws-cn, aws-us-gov) matches: the region already tells them apart. Case-insensitive, like the
  // claim key it is looked up under. Anchored at the start, so an ARN inside another namespace
  // (a query parameter, say) is not read as one.
  private static final Pattern GLUE_ARN_PATTERN =
      Pattern.compile("^(?:arn:)?aws(?:-[a-z]+)*:glue:([^:]+):([^:]+)", Pattern.CASE_INSENSITIVE);
  // An Athena ARN namespace, arn:aws:athena:{region}:{account}:..., which names the account its
  // tables live in.
  private static final Pattern ATHENA_ARN_PATTERN =
      Pattern.compile(
          "^(?:arn:)?aws(?:-[a-z]+)*:athena:([^:]+):([0-9]+)", Pattern.CASE_INSENSITIVE);
  // A namespace with no authority: a bare platform name such as "hive".
  private static final Pattern BARE_NAMESPACE = Pattern.compile("[A-Za-z][A-Za-z0-9+.-]*");
  public static final String WAREHOUSE_PATH_PATTERN = "/warehouse/";
  public static final String DB_SUFFIX = ".db/";

  public static final Map<String, String> PLATFORM_MAP =
      Stream.of(
              new String[][] {
                {"awsathena", "athena"}, {"sqlserver", "mssql"},
              })
          .collect(Collectors.toMap(data -> data[0], data -> data[1]));

  private OpenLineageToDataHub() {}

  public static Optional<DatasetUrn> convertOpenlineageDatasetToDatasetUrn(
      OpenLineage.Dataset dataset, DatahubOpenlineageConfig mappingConfig) {

    String namespace = dataset.getNamespace();
    String datasetName = dataset.getName();
    Optional<DatasetUrn> datahubUrn;

    if (dataset.getFacets() != null
        && dataset.getFacets().getSymlinks() != null
        && !mappingConfig.isDisableSymlinkResolution()) {
      String connectionKey = null;
      Optional<DatasetUrn> originalUrn =
          getDatasetUrnFromOlDataset(namespace, datasetName, null, mappingConfig);
      for (OpenLineage.SymlinksDatasetFacetIdentifiers symlink :
          dataset.getFacets().getSymlinks().getIdentifiers()) {
        if ("TABLE".equals(symlink.getType())) {
          // Before OpenLineage 0.17.1 the namespace started with "aws:glue:" and after that it was
          // changed to :arn:aws:glue:"
          boolean glueSymlink = isGlueSymlink(symlink.getNamespace(), mappingConfig);
          if (glueSymlink) {
            namespace = "glue";
          } else {
            namespace = mappingConfig.getHivePlatformAlias();
          }
          if (symlink.getName().startsWith(TABLE_PREFIX)) {
            datasetName = symlink.getName().replaceFirst(TABLE_PREFIX, "").replace("/", ".");
          } else {
            datasetName = symlink.getName();
          }
          // Derive the connection-instance map key from the symlink's own namespace before it is
          // flattened above (e.g. the Glue ARN, which "glue" alone can't recover). toConnectionKey
          // dispatches on the namespace protocol — it is not Glue-specific. A Glue ARN that is not
          // read as Glue gets no key: its table keeps the URN it had before, which no configured
          // connection applied to.
          boolean unreadGlueArn =
              !glueSymlink && GLUE_ARN_PATTERN.matcher(symlink.getNamespace()).lookingAt();
          connectionKey = unreadGlueArn ? null : toConnectionKey(symlink.getNamespace());
        }
      }
      Optional<DatasetUrn> symlinkedUrn =
          getDatasetUrnFromOlDataset(namespace, datasetName, connectionKey, mappingConfig);
      if (symlinkedUrn.isPresent() && originalUrn.isPresent()) {
        mappingConfig
            .getUrnAliases()
            .put(originalUrn.get().toString(), symlinkedUrn.get().toString());
      }
      datahubUrn = symlinkedUrn;
    } else {
      datahubUrn = getDatasetUrnFromOlDataset(namespace, datasetName, null, mappingConfig);
    }

    log.debug("Dataset URN: {}, alias_list: {}", datahubUrn, mappingConfig.getUrnAliases());
    // If we have the urn in urn aliases then we should use the alias instead of the original urn
    if (datahubUrn.isPresent()
        && mappingConfig.getUrnAliases().containsKey(datahubUrn.get().toString())) {
      try {
        datahubUrn =
            Optional.of(
                DatasetUrn.createFromString(
                    mappingConfig.getUrnAliases().get(datahubUrn.get().toString())));
        return datahubUrn;
      } catch (URISyntaxException e) {
        log.warn("Failed to create URN from alias: {}", e.getMessage());
        return Optional.empty();
      }
    }

    return datahubUrn;
  }

  private static Optional<DatasetUrn> getDatasetUrnFromOlDataset(
      String namespace,
      String datasetName,
      String connectionKeyOverride,
      DatahubOpenlineageConfig mappingConfig) {
    String platform;
    if (mappingConfig.isLowerCaseDatasetUrns()) {
      namespace = namespace.toLowerCase();
      datasetName = datasetName.toLowerCase();
    }

    if (namespace.contains(SCHEME_SEPARATOR)) {
      try {
        URI datasetUri;
        if (!namespace.endsWith("/") && !datasetName.startsWith("/")) {
          datasetUri = new URI(namespace + "/" + datasetName);
        } else {
          datasetUri = new URI(namespace + datasetName);
        }
        if (PLATFORM_MAP.containsKey(datasetUri.getScheme())) {
          platform = PLATFORM_MAP.get(datasetUri.getScheme());
        } else {
          platform = datasetUri.getScheme();
        }
        if (HdfsPlatform.isFsPlatformPrefix(platform)) {
          datasetName = datasetUri.getPath();
          try {
            HdfsPathDataset hdfsPathDataset = HdfsPathDataset.create(datasetUri, mappingConfig);
            DatasetUrn urn = hdfsPathDataset.urn();
            return Optional.of(urn);
          } catch (InstantiationException e) {
            log.warn(
                "Unable to create urn from namespace: {} and dataset {}.",
                redactedNamespace(namespace),
                datasetName);
            return Optional.empty();
          }
        }
      } catch (URISyntaxException e) {
        log.warn(
            "Unable to create URI from namespace: {} and dataset {}.",
            redactedNamespace(namespace),
            datasetName);
        return Optional.empty();
      }
    } else {
      platform = namespace;
      // Bare-namespace FS datasets (e.g. "file", "dbfs") have no scheme, so they don't flow through
      // HdfsPathDataset where file_partition_regexp is normally applied. Apply the opt-in regexp
      // here too — otherwise it is silently ignored for these platforms. Scoped to FS platforms so
      // non-FS bare namespaces (hive, the symlink-flattened glue) are unaffected.
      if (HdfsPlatform.isFsPlatformPrefix(platform)
          && mappingConfig.getFilePartitionRegexpPattern() != null) {
        datasetName =
            HdfsPathDataset.getRawNameWithoutPartition(
                datasetName, mappingConfig.getFilePartitionRegexpPattern());
      }
    }

    // The connection key drives per-connection platform_instance/env resolution. The caller
    // supplies
    // it for the symlink (Glue) case where `namespace` was flattened; otherwise derive it from the
    // namespace via the same protocol-dispatching utility.
    String connectionKey =
        connectionKeyOverride != null ? connectionKeyOverride : toConnectionKey(namespace);
    // When URNs are lowercased the dataset namespace is too (above), so the lookup key must match.
    // The symlink override is derived from the raw symlink namespace, which skips that lowercasing,
    // so normalize here to keep both paths consistent (matters for mixed-case hosts, e.g. Hive).
    if (connectionKey != null && mappingConfig.isLowerCaseDatasetUrns()) {
      connectionKey = connectionKey.toLowerCase(Locale.ROOT);
    }
    // Resolve the per-connection detail once; both platform_instance and env key off it.
    ConnectionInstanceDetail connectionDetail =
        connectionKey == null
            ? null
            : findConnection(
                mappingConfig.getConnectionInstanceMap(),
                connectionKey,
                mappingConfig.isLowerCaseDatasetUrns());
    if (!mappingConfig.getConnectionInstanceMap().isEmpty()) {
      // Surface every connection-key lookup so a configured `connections` entry that never matches
      // an emitted namespace (trailing slash, omitted port, sqlserver:// vs mssql, case when
      // lowerCaseUrns is off, or an authority-less namespace like hive/bigquery) is diagnosable —
      // otherwise the URN silently falls back to the global platform_instance/env and dangles.
      // A matched key equals a configured one, so it is logged whole. An unmatched key may hold
      // credentials, so the configured keys with its scheme are logged next to it instead.
      // The namespace can carry user:password@, so the dataset is named instead.
      log.debug(
          "Connection-instance lookup: namespace={} -> key={} -> matched={}{}",
          redactedNamespace(namespace),
          connectionDetail != null ? connectionKey : redactedNamespace(connectionKey),
          connectionDetail != null,
          connectionDetail != null
              ? ""
              : ", configured keys with this scheme: "
                  + configuredKeysWithScheme(
                      mappingConfig.getConnectionInstanceMap().keySet(), connectionKey));
    }
    String platformInstance = getPlatformInstance(mappingConfig, platform, connectionDetail);
    PlatformInstanceResolution.ResolvedEnv resolvedEnv =
        getEnv(mappingConfig, platform, connectionDetail);
    String env = resolvedEnv.value();
    PlatformInstanceRegistry registry = mappingConfig.getPlatformInstanceRegistry();
    if (registry != null && connectionKey != null) {
      // An ARN namespace has no scheme, so its dataset platform is the ARN itself. Its claim is
      // under the service's platform, which the URN takes only when that claim resolves: without
      // one the URN stays what it was before the registry.
      String arnPlatform = arnPlatform(namespace);
      String lookupPlatform = arnPlatform != null ? arnPlatform : platform;
      PlatformInstanceResolution.Result resolved =
          PlatformInstanceResolution.resolve(
              registry,
              connectionKey,
              lookupPlatform,
              platformInstance,
              resolvedEnv,
              lookupPlatform + " dataset " + datasetName);
      platformInstance = resolved.platformInstance();
      env = resolved.env();
      if (arnPlatform != null
          && (resolved.outcome() == PlatformInstanceResolution.Outcome.REGISTRY
              || resolved.outcome() == PlatformInstanceResolution.Outcome.REGISTRY_DISPUTED)) {
        platform = arnPlatform;
        // Named as the service's own source names it, as the symlink path does: OpenLineage
        // names a Glue table table/{database}/{table}, the Glue source {database}.{table}.
        if ("glue".equals(arnPlatform) && datasetName.startsWith(TABLE_PREFIX)) {
          datasetName = datasetName.substring(TABLE_PREFIX.length()).replace("/", ".");
        }
      }
    }
    DatasetUrn urn = DatahubUtils.createDatasetUrn(platform, platformInstance, datasetName, env);
    return Optional.of(urn);
  }

  /**
   * The namespace as it may be logged. OpenLineage producers do not always strip credentials: when
   * a JDBC password holds "?", "#" or ";", their sanitizers leave e.g. "postgresql://user:pass",
   * which cannot be told apart from host:port. So only the scheme of an authority is logged; bare
   * platform names and Glue ARNs, which hold no credentials, are logged whole.
   */
  public static String redactedNamespace(String namespace) {
    if (namespace == null
        || BARE_NAMESPACE.matcher(namespace).matches()
        || GLUE_ARN_PATTERN.matcher(namespace).matches()) {
      return namespace;
    }
    int separator = namespace.indexOf(SCHEME_SEPARATOR);
    return (separator > 0 ? namespace.substring(0, separator + SCHEME_SEPARATOR.length()) : "")
        + "<redacted>";
  }

  /** The configured connection keys with the same scheme as {@code key}, sorted. */
  public static List<String> configuredKeysWithScheme(Set<String> configured, String key) {
    int separator = key == null ? -1 : key.indexOf(SCHEME_SEPARATOR);
    if (separator <= 0) {
      return Collections.emptyList();
    }
    String scheme = key.substring(0, separator + SCHEME_SEPARATOR.length());
    return configured.stream()
        .filter(k -> k.startsWith(scheme))
        .sorted()
        .collect(Collectors.toList());
  }

  /**
   * Whether a TABLE symlink names a Glue table. Every AWS partition's ARN does, but before the
   * registry only the commercial partition's was read that way, and a Glue table in another
   * partition was named under the Hive alias. Such a table keeps that URN until a claim the sender
   * may read resolves its catalog: only then does it meet what the Glue source ingested.
   */
  private static boolean isGlueSymlink(
      String symlinkNamespace, DatahubOpenlineageConfig mappingConfig) {
    if (symlinkNamespace.startsWith("aws:glue:") || symlinkNamespace.startsWith("arn:aws:glue:")) {
      return true;
    }
    PlatformInstanceRegistry registry = mappingConfig.getPlatformInstanceRegistry();
    if (registry == null || !GLUE_ARN_PATTERN.matcher(symlinkNamespace).lookingAt()) {
      return false;
    }
    try {
      return registry.lookup(symlinkNamespace, "glue").isPresent();
    } catch (RuntimeException | LinkageError e) {
      // The registry only ever adds to a URN; an unreadable one leaves it as it was.
      return false;
    }
  }

  /** The DataHub platform an ARN namespace names, or null when it is not a Glue or Athena ARN. */
  @Nullable
  private static String arnPlatform(String namespace) {
    if (GLUE_ARN_PATTERN.matcher(namespace).lookingAt()) {
      return "glue";
    }
    if (ATHENA_ARN_PATTERN.matcher(namespace).lookingAt()) {
      return "athena";
    }
    return null;
  }

  /**
   * Converts an OpenLineage dataset namespace to the connection-instance map key, dispatching on
   * the namespace's protocol. Not platform-specific:
   *
   * <ul>
   *   <li>Glue arrives as an ARN ({@code arn:aws:glue:{region}:{account}}, or the pre-0.17.1 {@code
   *       aws:glue:...} form) rather than a {@code scheme://authority} URI — normalized to the
   *       canonical ARN authority (account + region). An Athena ARN ({@code
   *       arn:aws:athena:{region}:{account}:...}) is normalized the same way.
   *   <li>URI namespaces ({@code snowflake://...}, {@code postgres://host:port}, {@code
   *       kafka://...}, …) carry the connection authority directly and are used verbatim.
   *   <li>A bare platform name (e.g. {@code hive}, or the symlink-flattened {@code glue}) has no
   *       connection authority.
   * </ul>
   *
   * Returns null when no connection key applies. This is the single place that decides, per
   * protocol, how a namespace maps to a key — extend it here for new protocols.
   */
  public static String toConnectionKey(String olNamespace) {
    if (olNamespace == null) {
      return null;
    }
    Matcher glueArn = GLUE_ARN_PATTERN.matcher(olNamespace);
    if (glueArn.lookingAt()) {
      // The region keeps its case: a configured `connections` key matches the job's own spelling,
      // and the registry folds case itself when it builds the claim key.
      return "arn:aws:glue:" + glueArn.group(1) + ":" + glueArn.group(2);
    }
    Matcher athenaArn = ATHENA_ARN_PATTERN.matcher(olNamespace);
    if (athenaArn.lookingAt()) {
      return "arn:aws:athena:" + athenaArn.group(1) + ":" + athenaArn.group(2);
    }
    if (olNamespace.contains(SCHEME_SEPARATOR)) {
      return olNamespace;
    }
    return null;
  }

  // The env, and whether config set it: a registry claim may only replace a defaulted env.
  private static PlatformInstanceResolution.ResolvedEnv getEnv(
      DatahubOpenlineageConfig mappingConfig, String platform, ConnectionInstanceDetail detail) {
    if (detail != null && detail.getEnvName().isPresent()) {
      // env is validated at config-load time, so it is used directly here.
      return new PlatformInstanceResolution.ResolvedEnv(detail.getEnvName().get(), true);
    }
    if (mappingConfig.getPathSpecs() != null
        && mappingConfig.getPathSpecs().containsKey(platform)) {
      List<PathSpec> pathSpecs = mappingConfig.getPathSpecs().get(platform);
      for (PathSpec pathSpec : pathSpecs) {
        Optional<FabricType> pathSpecEnv = pathSpec.envAsFabricType();
        if (pathSpecEnv.isPresent()) {
          // Built-in values only, as before: an unknown value is ignored rather than used as a
          // custom env, so a misconfigured path spec keeps falling back to the job env.
          return new PlatformInstanceResolution.ResolvedEnv(pathSpecEnv.get().name(), true);
        }
      }
    }
    return new PlatformInstanceResolution.ResolvedEnv(
        mappingConfig.getEnv(), mappingConfig.isEnvExplicit());
  }

  private static String getPlatformInstance(
      DatahubOpenlineageConfig mappingConfig, String platform, ConnectionInstanceDetail detail) {
    // Cross-platform lineage: resolve the upstream connection's instance first via an explicit
    // connection->instance mapping, so datasets from different accounts/regions/hosts in one job
    // get
    // distinct, correct URNs instead of collapsing to a single instance.
    if (detail != null && detail.getPlatformInstance().isPresent()) {
      return detail.getPlatformInstance().get();
    }
    // Use the platform instance from the path spec if it is present otherwise use the one from the
    // commonDatasetPlatformInstance
    String platformInstance = mappingConfig.getCommonDatasetPlatformInstance();
    if (mappingConfig.getPathSpecs() != null
        && mappingConfig.getPathSpecs().containsKey(platform)) {
      List<PathSpec> pathSpecs = mappingConfig.getPathSpecs().get(platform);
      for (PathSpec pathSpec : pathSpecs) {
        if (pathSpec.getPlatformInstance().isPresent()) {
          return pathSpec.getPlatformInstance().get();
        }
      }
    }
    return platformInstance;
  }

  public static GlobalTags generateTags(List<String> tags) {
    tags.sort(String::compareToIgnoreCase);
    GlobalTags globalTags = new GlobalTags();
    TagAssociationArray tagAssociationArray = new TagAssociationArray();
    for (String tag : tags) {
      TagAssociation tagAssociation = new TagAssociation();
      tagAssociation.setTag(new TagUrn(tag));
      tagAssociationArray.add(tagAssociation);
    }
    globalTags.setTags(tagAssociationArray);
    return globalTags;
  }

  private static final String DOMAIN_ENTITY_TYPE = "domain";

  public static Domains generateDomains(List<String> domains) {
    // Copy before sorting: the caller's list is a shared, possibly immutable config value.
    List<String> sortedDomains = domains == null ? new ArrayList<>() : new ArrayList<>(domains);
    sortedDomains.sort(String::compareToIgnoreCase);
    Domains datahubDomains = new Domains();
    UrnArray domainArray = new UrnArray();
    for (String domain : sortedDomains) {
      try {
        Urn domainUrn = Urn.createFromString(domain);
        if (!DOMAIN_ENTITY_TYPE.equals(domainUrn.getEntityType())) {
          log.warn(
              "Skipping '{}': expected a domain URN (urn:li:domain:<id>) but got entity type '{}'.",
              domain,
              domainUrn.getEntityType());
          continue;
        }
        // "urn:li:domain" parses with entity type "domain" but carries no id, so the entity key
        // has to be checked separately.
        if (domainUrn.getEntityKey().size() == 0) {
          log.warn("Skipping '{}': a domain URN must carry an id (urn:li:domain:<id>).", domain);
          continue;
        }
        domainArray.add(domainUrn);
      } catch (URISyntaxException e) {
        log.warn(
            "Skipping domain '{}': a full domain URN is required (urn:li:domain:<id>), "
                + "a domain name cannot be resolved here.",
            domain);
      }
    }
    if (domainArray.isEmpty() && !sortedDomains.isEmpty()) {
      log.warn(
          "None of the configured domains {} could be parsed as domain URNs; "
              + "no domains aspect will be emitted.",
          domains);
    }
    datahubDomains.setDomains(domainArray);
    return datahubDomains;
  }

  public static Urn dataPlatformInstanceUrn(String platform, String instance) {
    return new Urn(
        "dataPlatformInstance",
        new TupleKey(Arrays.asList(new DataPlatformUrn(platform).toString(), instance)));
  }

  public static DatahubJob convertRunEventToJob(
      OpenLineage.RunEvent event, DatahubOpenlineageConfig datahubConf)
      throws IOException, URISyntaxException {
    DatahubJob.DatahubJobBuilder jobBuilder = DatahubJob.builder();

    if (event.getEventTime() != null) {
      jobBuilder.eventTime(event.getEventTime().toInstant().toEpochMilli());
    }

    // The event is logged at debug only: producers other than our Spark agent may leave a JDBC
    // password in a dataset namespace, and every OpenLineage endpoint call reaches this line.
    log.info(
        "Converting OpenLineage event {} for run {}",
        event.getEventType(),
        event.getRun() == null ? null : event.getRun().getRunId());
    log.debug("Emitting lineage: {}", OpenLineageClientUtils.toJson(event));
    DataFlowInfo dfi = convertRunEventToDataFlowInfo(event, datahubConf.getPipelineName());

    DataFlowUrn dataFlowUrn =
        getFlowUrn(
            event.getJob().getNamespace(),
            event.getJob().getName(),
            runProcessingEngine(event),
            event.getProducer(),
            datahubConf);
    jobBuilder.flowUrn(dataFlowUrn);
    applyJobFacets(jobBuilder, dataFlowUrn, event.getJob(), event.getEventTime(), datahubConf);

    StringMap customProperties = generateCustomProperties(event, true);
    dfi.setCustomProperties(customProperties);

    // The DataFlow description is the *flow's* own description, not the job's. The OpenLineage
    // DocumentationJobFacet describes the job and is written to the DataJob (see
    // convertJobToDataJob),
    // not here — a job-level description doesn't describe the flow, and with many jobs per flow
    // each
    // would overwrite the others. The only flow-level description OpenLineage carries is the
    // Airflow
    // DAG description in the airflow custom run facet, which getFlowDescription reads.
    String flowDescription = getFlowDescription(event);
    if (flowDescription != null) {
      dfi.setDescription(flowDescription);
    }
    jobBuilder.dataFlowInfo(dfi);

    // Airflow-style DAG tags live in the run facet and stay on the DataFlow (backward compatible).
    GlobalTags flowTags = generateTags(event);
    jobBuilder.flowGlobalTags(flowTags);

    DatahubJob datahubJob = jobBuilder.build();
    convertJobToDataJob(datahubJob, event, datahubConf);
    return datahubJob;
  }

  /**
   * The job-level aspects a RunEvent and a JobEvent derive the same way, kept in one place so the
   * two paths cannot drift: an entity described by both must not change depending on which event
   * arrived last.
   */
  private static void applyJobFacets(
      DatahubJob.DatahubJobBuilder jobBuilder,
      DataFlowUrn dataFlowUrn,
      OpenLineage.Job job,
      ZonedDateTime eventTime,
      DatahubOpenlineageConfig datahubConf) {
    if (datahubConf.getPlatformInstance() != null) {
      DataPlatformInstance dpi =
          new DataPlatformInstance()
              .setPlatform(new DataPlatformUrn(dataFlowUrn.getOrchestratorEntity()))
              .setInstance(
                  dataPlatformInstanceUrn(
                      dataFlowUrn.getOrchestratorEntity(), datahubConf.getPlatformInstance()));
      jobBuilder.flowPlatformInstance(dpi);
      // Stamp the same instance on the DataJob so the job entity carries its own
      // DataPlatformInstance aspect, not just the instance embedded in the parent DataFlow URN.
      jobBuilder.jobPlatformInstance(dpi);
    }

    // Ownership comes from the OpenLineage OwnershipJobFacet (a job facet), so it belongs on the
    // DataJob.
    jobBuilder.jobOwnership(generateOwnership(job));

    // SourceCodeLocationJobFacet points at the code that produced this job.
    jobBuilder.jobInstitutionalMemory(getSourceCodeLocation(job, eventTime));

    // Standard OpenLineage TagsJobFacet tags are a job facet, so they go on the DataJob.
    jobBuilder.jobGlobalTags(generateJobTags(job));

    // OpenLineage has no domain facet, so domains come from configuration only. An empty or
    // fully-rejected list yields an empty aspect, which DatahubJob then declines to emit.
    Domains domains = generateDomains(datahubConf.getDomains());
    jobBuilder.flowDomains(domains);
    jobBuilder.jobDomains(domains);
  }

  static void forEachValue(Map<String, Object> source, StringMap customProperties) {
    for (final Map.Entry<String, Object> entry : source.entrySet()) {
      if (entry.getValue() instanceof Map) {
        @SuppressWarnings("unchecked")
        Map<String, Object> nestedMap = (Map<String, Object>) entry.getValue();
        forEachValue(nestedMap, customProperties);
      } else {
        customProperties.put(entry.getKey(), entry.getValue().toString());
      }
    }
  }

  private static Ownership generateOwnership(OpenLineage.Job job) {
    Ownership ownership = new Ownership();
    OwnerArray owners = new OwnerArray();
    if ((job.getFacets() != null) && (job.getFacets().getOwnership() != null)) {
      for (OpenLineage.OwnershipJobFacetOwners ownerFacet :
          job.getFacets().getOwnership().getOwners()) {
        // A blank name would mint urn:li:corpuser: with no identity behind it, which is a
        // catalog entry nobody can act on. The dataset path already guards this; the job path
        // did not.
        if (ownerFacet.getName() == null || ownerFacet.getName().trim().isEmpty()) {
          log.warn("Skipping OpenLineage job owner with no name");
          continue;
        }
        Owner owner = new Owner();
        try {
          owner.setOwner(Urn.createFromString(URN_LI_CORPUSER + ownerFacet.getName().trim()));
          owner.setType(mapOwnershipType(ownerFacet.getType()));
          OwnershipSource source = new OwnershipSource();
          source.setType(OwnershipSourceType.SERVICE);
          owner.setSource(source);
          owners.add(owner);
        } catch (URISyntaxException e) {
          log.warn("Unable to create owner urn for owner: {}", ownerFacet.getName());
        }
      }
    }
    // Null rather than an empty aspect, like getDatasetOwnership: the coalescer keeps the first
    // non-null ownership it sees, so an empty one from an early event would hide later owners.
    if (owners.isEmpty()) {
      return null;
    }
    ownership.setOwners(owners);
    try {
      AuditStamp auditStamp = new AuditStamp();
      auditStamp.setActor(Urn.createFromString(URN_LI_CORPUSER_DATAHUB));
      auditStamp.setTime(System.currentTimeMillis());
      ownership.setLastModified(auditStamp);
    } catch (URISyntaxException e) {
      log.warn("Unable to create actor urn for actor: {}", URN_LI_CORPUSER_DATAHUB);
    }
    return ownership;
  }

  /**
   * Best-effort map an OpenLineage owner {@code type} (a free-text string, e.g. {@code DEVELOPER})
   * onto a DataHub {@link OwnershipType}. Unknown or blank values fall back to {@code
   * TECHNICAL_OWNER}.
   */
  private static OwnershipType mapOwnershipType(String openLineageType) {
    if (openLineageType != null && !openLineageType.trim().isEmpty()) {
      try {
        OwnershipType type = OwnershipType.valueOf(openLineageType.trim().toUpperCase(Locale.ROOT));
        // $UNKNOWN fails aspect validation, and CUSTOM is only meaningful with a typeUrn, which an
        // OpenLineage owner facet cannot carry.
        if (type != OwnershipType.$UNKNOWN && type != OwnershipType.CUSTOM) {
          return type;
        }
      } catch (IllegalArgumentException e) {
        log.debug(
            "Unknown OpenLineage owner type '{}', defaulting to TECHNICAL_OWNER", openLineageType);
      }
    }
    return OwnershipType.TECHNICAL_OWNER;
  }

  /**
   * Extract tags from the standard OpenLineage {@code TagsJobFacet} (a job facet). Each key/value
   * pair becomes a {@code key:value} tag (or just {@code key} when the value is empty). Returns
   * {@code null} when no tags are present.
   */
  private static GlobalTags generateJobTags(OpenLineage.Job job) {
    if (job == null
        || job.getFacets() == null
        || job.getFacets().getTags() == null
        || job.getFacets().getTags().getTags() == null) {
      return null;
    }
    List<String> tagNames = new LinkedList<>();
    for (OpenLineage.TagsJobFacetFields tag : job.getFacets().getTags().getTags()) {
      String key = tag.getKey();
      if (key == null || key.trim().isEmpty()) {
        continue;
      }
      String value = tag.getValue();
      tagNames.add(
          (value == null || value.trim().isEmpty()) ? key.trim() : key.trim() + ":" + value.trim());
    }
    if (tagNames.isEmpty()) {
      return null;
    }
    return generateTags(tagNames);
  }

  private static String getDescription(OpenLineage.Job job) {
    if (job.getFacets() != null && job.getFacets().getDocumentation() != null) {
      return job.getFacets().getDocumentation().getDescription();
    }
    return null;
  }

  private static UpstreamLineage getFineGrainedLineage(
      OpenLineage.Dataset dataset, DatahubOpenlineageConfig mappingConfig, OpenLineage.Job job) {
    FineGrainedLineageArray fgla = new FineGrainedLineageArray();
    UpstreamArray upstreams = new UpstreamArray();

    if ((dataset.getFacets() == null) || (dataset.getFacets().getColumnLineage() == null)) {
      return null;
    }

    OpenLineage.ColumnLineageDatasetFacet columnLineage = dataset.getFacets().getColumnLineage();
    // Per OpenLineage spec
    // (https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json),
    // "fields" is a required property. However, the OpenLineage Java client may return null
    // when the fields object is empty {} or when producers (like Trino) omit it.
    // We handle this gracefully to avoid NPE.
    if (columnLineage.getFields() == null) {
      log.warn(
          "ColumnLineageDatasetFacet has null fields for dataset '{}' - skipping fine-grained lineage extraction. "
              + "This may occur when the producer sends an empty fields object or omits it entirely.",
          dataset.getName());
      return null;
    }

    boolean includeIndirect = mappingConfig.isIncludeIndirectColumnLineage();

    Set<Map.Entry<String, OpenLineage.ColumnLineageDatasetFacetFieldsAdditional>> fields =
        columnLineage.getFields().getAdditionalProperties().entrySet();
    for (Map.Entry<String, OpenLineage.ColumnLineageDatasetFacetFieldsAdditional> field : fields) {
      Optional<DatasetUrn> datasetUrn =
          convertOpenlineageDatasetToDatasetUrn(dataset, mappingConfig);
      if (!datasetUrn.isPresent()) {
        continue;
      }
      Urn downstreamUrn = schemaFieldUrn(datasetUrn.get(), field.getKey());

      // Every input column of this output field keeps its own transformations. OpenLineage states
      // them per (output, input) pair, and a column that only took part in a GROUP BY must not end
      // up advertising the DIRECT:IDENTITY that a sibling column earned.
      Map<Urn, LinkedHashSet<String>> transformationsByUpstream = new LinkedHashMap<>();
      // Transformations belonging to inputs that indirect filtering drops. They describe the query
      // rather than any surviving pair, but with those inputs gone there is nowhere else for them
      // to live, so they are folded back in below.
      LinkedHashSet<String> droppedTransformations = new LinkedHashSet<>();

      for (OpenLineage.InputField inputField : field.getValue().getInputFields()) {
        LinkedHashSet<String> own = new LinkedHashSet<>();
        if (inputField.getTransformations() != null) {
          for (OpenLineage.InputFieldTransformations transformation :
              inputField.getTransformations()) {
            own.add(String.format("%s:%s", transformation.getType(), transformation.getSubtype()));
          }
        }

        // Drop input fields whose only role is INDIRECT (JOIN/FILTER/GROUP BY) when the caller
        // opts out. Mixed DIRECT+INDIRECT and DIRECT-only fields pass.
        if (!includeIndirect && isIndirectOnly(inputField)) {
          droppedTransformations.addAll(own);
          continue;
        }

        OpenLineage.Dataset staticDataset =
            new OpenLineage.StaticDatasetBuilder()
                .name(inputField.getName())
                .namespace(inputField.getNamespace())
                .build();
        Optional<DatasetUrn> upstreamDatasetUrn =
            convertOpenlineageDatasetToDatasetUrn(staticDataset, mappingConfig);
        if (!upstreamDatasetUrn.isPresent()) {
          continue;
        }
        Urn datasetFieldUrn = schemaFieldUrn(upstreamDatasetUrn.get(), inputField.getField());
        // A producer may name the same column twice for one output; merge rather than duplicate.
        transformationsByUpstream
            .computeIfAbsent(datasetFieldUrn, k -> new LinkedHashSet<>())
            .addAll(own);

        if (upstreams.stream()
            .noneMatch(
                upstream ->
                    upstream.getDataset().toString().equals(upstreamDatasetUrn.get().toString()))) {
          upstreams.add(
              new Upstream()
                  .setDataset(upstreamDatasetUrn.get())
                  .setType(DatasetLineageType.TRANSFORMED));
        }
      }

      if (transformationsByUpstream.isEmpty()) {
        continue;
      }

      for (Map.Entry<Urn, LinkedHashSet<String>> pair : transformationsByUpstream.entrySet()) {
        LinkedHashSet<String> tags = new LinkedHashSet<>(pair.getValue());
        tags.addAll(droppedTransformations);

        FineGrainedLineage fgl = new FineGrainedLineage();
        fgl.setUpstreams(new UrnArray(Collections.singletonList(pair.getKey())));
        fgl.setUpstreamType(FineGrainedLineageUpstreamType.FIELD_SET);
        fgl.setDownstreams(new UrnArray(Collections.singletonList(downstreamUrn)));
        fgl.setDownstreamType(FineGrainedLineageDownstreamType.FIELD_SET);
        fgl.setConfidenceScore(0.5f);
        fgl.setTransformOperation(transformOperation(tags, job));
        fgla.add(fgl);
      }
    }

    UpstreamLineage upstreamLineage = new UpstreamLineage();
    upstreamLineage.setFineGrainedLineages(fgla);
    upstreamLineage.setUpstreams(upstreams);
    return upstreamLineage;
  }

  /**
   * The transformation label for one (downstream, upstream) pair: its own transformation tags, and
   * the SQL the job ran when the job facet carries it.
   */
  private static String transformOperation(LinkedHashSet<String> tags, OpenLineage.Job job) {
    String combined =
        tags.isEmpty()
            ? ""
            : tags.stream().sorted(String.CASE_INSENSITIVE_ORDER).collect(Collectors.joining(","));

    if (job != null
        && job.getFacets() != null
        && job.getFacets().getSql() != null
        && job.getFacets().getSql().getQuery() != null) {
      String sqlQuery = job.getFacets().getSql().getQuery();
      if (!sqlQuery.trim().isEmpty()) {
        return combined.isEmpty() ? sqlQuery : "-- " + combined + "\n" + sqlQuery;
      }
    }
    return combined;
  }

  private static boolean isIndirectOnly(OpenLineage.InputField inputField) {
    List<OpenLineage.InputFieldTransformations> transformations = inputField.getTransformations();
    if (transformations == null || transformations.isEmpty()) {
      return false;
    }
    for (OpenLineage.InputFieldTransformations t : transformations) {
      if (!"INDIRECT".equalsIgnoreCase(t.getType())) {
        return false;
      }
    }
    return true;
  }

  // The Airflow OpenLineage provider ships DAG metadata in a custom run facet
  // (run.facets.airflow.dag). Returns that dag property map, or null when the event is not from
  // Airflow / has no dag facet.
  private static Map<String, Object> getAirflowDagProperties(OpenLineage.RunEvent event) {
    if (event.getRun() == null
        || event.getRun().getFacets() == null
        || event.getRun().getFacets().getAdditionalProperties() == null
        || event.getRun().getFacets().getAdditionalProperties().get("airflow") == null
        || event
                .getRun()
                .getFacets()
                .getAdditionalProperties()
                .get("airflow")
                .getAdditionalProperties()
            == null) {
      return null;
    }
    Object dag =
        event
            .getRun()
            .getFacets()
            .getAdditionalProperties()
            .get("airflow")
            .getAdditionalProperties()
            .get("dag");
    if (dag instanceof Map) {
      @SuppressWarnings("unchecked")
      Map<String, Object> dagProperties = (Map<String, Object>) dag;
      return dagProperties;
    }
    return null;
  }

  // DataFlow (= Airflow DAG) description. Sourced from the Airflow custom run facet's
  // dag.description
  // — the DAG's own description, present on every task event — rather than the job's
  // DocumentationJobFacet (which describes the task and belongs on the DataJob). Foolproof for
  // Airflow because it is gated on the Airflow facet; other producers have no flow-level
  // description.
  private static String getFlowDescription(OpenLineage.RunEvent event) {
    Map<String, Object> dagProperties = getAirflowDagProperties(event);
    if (dagProperties != null && dagProperties.get("description") instanceof String) {
      String description = ((String) dagProperties.get("description")).trim();
      if (!description.isEmpty()) {
        return description;
      }
    }
    // We deliberately do NOT infer a flow-level event from the ABSENCE of a ParentRunFacet and
    // write its DocumentationJobFacet to the DataFlow. ParentRunFacet presence reliably means
    // "task", but its absence is ambiguous: OpenLineage does not guarantee every event carries
    // every facet, and producers omit the parent inconsistently (some Spark events send it,
    // others do not). Treating "no parent" as "this is the flow" causes false positives and
    // re-introduces the multi-task overwrite problem. The Airflow DAG facet above is the only
    // reliable positive flow-description signal.
    return null;
  }

  private static GlobalTags generateTags(OpenLineage.RunEvent event) {
    Map<String, Object> dagProperties = getAirflowDagProperties(event);
    if (dagProperties == null) {
      return null;
    }
    if (dagProperties.get("tags") != null) {
      try {
        JSONArray arr = new JSONArray(((String) dagProperties.get("tags")).replace("'", "\""));
        LinkedList<String> tags = new LinkedList<>();
        for (int i = 0; i < arr.length(); i++) {
          tags.add(arr.getString(i));
        }
        return generateTags(tags);
      } catch (JSONException e) {
        log.warn("Unable to parse tags from airflow properties: {}", e.getMessage());
        return null;
      }
    }

    return null;
  }

  private static StringMap generateCustomProperties(
      OpenLineage.RunEvent event, boolean flowProperties) {
    StringMap customProperties = new StringMap();

    if (!flowProperties) {
      customProperties.putAll(jobTypeProperties(event.getJob()));
    }
    if ((event.getRun().getFacets() != null)
        && (event.getRun().getFacets().getProcessing_engine() != null)) {
      if (event.getRun().getFacets().getProcessing_engine().getName() != null) {
        customProperties.put(
            PROCESSING_ENGINE_KEY, event.getRun().getFacets().getProcessing_engine().getName());
      }

      if (event.getRun().getFacets().getProcessing_engine().getVersion() != null) {
        customProperties.put(
            PROCESSING_ENGINE_VERSION_KEY,
            event.getRun().getFacets().getProcessing_engine().getVersion());
      }
      if (event.getRun().getFacets().getProcessing_engine().getOpenlineageAdapterVersion()
          != null) {
        customProperties.put(
            OPENLINEAGE_ADAPTER_VERSION_KEY,
            event.getRun().getFacets().getProcessing_engine().getOpenlineageAdapterVersion());
      }
    }

    if ((event.getRun().getFacets() == null)
        || (event.getRun().getFacets().getAdditionalProperties() == null)) {
      return customProperties;
    }

    for (Map.Entry<String, OpenLineage.RunFacet> entry :
        event.getRun().getFacets().getAdditionalProperties().entrySet()) {
      processRunFacetEntry(entry, customProperties, flowProperties);
    }
    return customProperties;
  }

  private static void processRunFacetEntry(
      Map.Entry<String, OpenLineage.RunFacet> entry,
      StringMap customProperties,
      boolean flowProperties) {
    switch (entry.getKey()) {
      case "spark_jobDetails":
        processSparkJobDetails(entry.getValue(), customProperties);
        break;
      case "processing_engine":
        processProcessingEngine(entry.getValue(), customProperties);
        break;
      case "spark_version":
        processSparkVersion(entry.getValue(), customProperties);
        break;
      case "spark_properties":
        processSparkProperties(entry.getValue(), customProperties);
        break;
      case "airflow":
        processAirflowProperties(entry.getValue(), customProperties, flowProperties);
        break;
      case "spark.logicalPlan":
        processSparkLogicalPlan(entry.getValue(), customProperties, flowProperties);
        break;
      case "unknownSourceAttribute":
        processUnknownSourceAttributes(entry.getValue(), customProperties, flowProperties);
        break;
      default:
        break;
    }
  }

  private static void processSparkJobDetails(
      OpenLineage.RunFacet facet, StringMap customProperties) {
    Map<String, Object> properties = facet.getAdditionalProperties();
    if (properties.get("jobId") != null) {
      customProperties.put(JOB_ID_KEY, properties.get("jobId").toString());
    }
    if (properties.get("jobDescription") != null) {
      customProperties.put(JOB_DESCRIPTION_KEY, (String) properties.get("jobDescription"));
    }
    if (properties.get("jobGroup") != null) {
      customProperties.put(JOB_GROUP_KEY, (String) properties.get("jobGroup"));
    }
    if (properties.get("jobCallSite") != null) {
      customProperties.put(JOB_CALL_SITE_KEY, (String) properties.get("jobCallSite"));
    }
  }

  private static void processProcessingEngine(
      OpenLineage.RunFacet facet, StringMap customProperties) {
    Map<String, Object> properties = facet.getAdditionalProperties();
    if (properties.get("name") != null) {
      customProperties.put(PROCESSING_ENGINE_KEY, (String) properties.get("name"));
    }
    if (properties.get("version") != null) {
      customProperties.put(PROCESSING_ENGINE_VERSION_KEY, (String) properties.get("version"));
    }
    if (properties.get("openlineageAdapterVersion") != null) {
      customProperties.put(
          OPENLINEAGE_ADAPTER_VERSION_KEY, (String) properties.get("openlineageAdapterVersion"));
    }
  }

  private static void processSparkVersion(OpenLineage.RunFacet facet, StringMap customProperties) {
    Map<String, Object> properties = facet.getAdditionalProperties();
    if (properties.get("spark-version") != null) {
      customProperties.put(SPARK_VERSION_KEY, (String) properties.get("spark-version"));
    }
    if (properties.get("openlineage-spark-version") != null) {
      customProperties.put(
          OPENLINEAGE_SPARK_VERSION_KEY, (String) properties.get("openlineage-spark-version"));
    }
  }

  private static void processSparkProperties(
      OpenLineage.RunFacet facet, StringMap customProperties) {
    if (facet != null) {
      @SuppressWarnings("unchecked")
      Map<String, Object> sparkProperties =
          (Map<String, Object>) facet.getAdditionalProperties().get("properties");
      log.info("Spark properties: {}, Properties: {}", facet, sparkProperties);
      if (sparkProperties != null) {
        forEachValue(sparkProperties, customProperties);
      }
    }
  }

  private static void processAirflowProperties(
      OpenLineage.RunFacet facet, StringMap customProperties, boolean flowProperties) {
    @SuppressWarnings("unchecked")
    Map<String, Object> airflowProperties =
        flowProperties
            ? (Map<String, Object>) facet.getAdditionalProperties().get("dag")
            : (Map<String, Object>) facet.getAdditionalProperties().get("task");
    if (airflowProperties != null) {
      forEachValue(airflowProperties, customProperties);
    }
  }

  private static void processSparkLogicalPlan(
      OpenLineage.RunFacet facet, StringMap customProperties, boolean flowProperties) {
    if (flowProperties) {
      JSONObject jsonObject = new JSONObject(facet.getAdditionalProperties());
      customProperties.put(SPARK_LOGICAL_PLAN_KEY, jsonObject.toString());
    }
  }

  private static void processUnknownSourceAttributes(
      OpenLineage.RunFacet facet, StringMap customProperties, boolean flowProperties) {
    if (!flowProperties) {
      @SuppressWarnings("unchecked")
      List<Map<String, Object>> unknownItems =
          (List<Map<String, Object>>)
              facet.getAdditionalProperties().getOrDefault("unknownItems", Collections.emptyList());
      for (Map<String, Object> item : unknownItems) {
        forEachValue(item, customProperties);
      }
    }
  }

  // Helper method to check for RDD transformations that don't create new datasets
  private static boolean isNonMaterializingRddTransformation(String jobName) {
    // These transformations work on the same logical dataset without materializing new ones
    String[] nonMaterializingTransformations = {
      // Element-wise transformations (1-to-1 mapping)
      "map_parallel_collection",
      "map_text_file",
      "map_hadoopfile",
      "map_partitions_parallel_collection",
      "map_partitions_text_file",
      "map_partitions_hadoopfile",
      "flatmap_parallel_collection",
      "flatmap_text_file",
      "flatmap_hadoopfile",

      // Filtering operations (subset of same dataset)
      "filter_parallel_collection",
      "filter_text_file",
      "filter_hadoopfile",

      // Deduplication (subset of same dataset)
      "distinct_parallel_collection",
      "distinct_text_file",
      "distinct_hadoopfile"
    };

    for (String transformation : nonMaterializingTransformations) {
      if (jobName.endsWith(transformation)) {
        return true;
      }
    }

    return false;
  }

  private static void convertJobToDataJob(
      DatahubJob datahubJob, OpenLineage.RunEvent event, DatahubOpenlineageConfig datahubConf)
      throws URISyntaxException {

    OpenLineage.Job job = event.getJob();
    DataJobInfo dji = new DataJobInfo();

    log.debug("Datahub Config: {}", datahubConf);

    // Extract job names using helper method
    JobNameResult jobNames = extractJobNames(job, event, datahubConf);

    // Set the display name
    dji.setName(jobNames.displayName);

    DataFlowUrn flowUrn =
        getFlowUrn(
            event.getJob().getNamespace(),
            job.getName(), // Use original job name for flow URN
            runProcessingEngine(event),
            event.getProducer(),
            datahubConf);

    dji.setFlowUrn(flowUrn);
    dji.setType(DataJobInfo.Type.create(flowUrn.getOrchestratorEntity()));

    // Use the jobNameForUrn (which includes table name for MERGE commands)
    DataJobUrn dataJobUrn = new DataJobUrn(flowUrn, jobNames.urnName);
    datahubJob.setJobUrn(dataJobUrn);

    StringMap customProperties = generateCustomProperties(event, false);
    dji.setCustomProperties(customProperties);

    TimeStamp timestamp = new TimeStamp();

    if (event.getEventTime() != null) {
      dji.setCreated(timestamp.setTime(event.getEventTime().toInstant().toEpochMilli()));
    }

    String description = getDescription(event.getJob());
    if (description != null) {
      dji.setDescription(description);
    }
    datahubJob.setJobInfo(dji);

    // Process inputs and outputs
    boolean inputsEqualOutputs = checkInputsEqualOutputs(event, job, datahubConf);

    processJobInputs(
        datahubJob, event.getInputs(), event.getJob(), event.getEventTime(), datahubConf);

    if (!inputsEqualOutputs) {
      processJobOutputs(
          datahubJob, event.getOutputs(), event.getJob(), event.getEventTime(), datahubConf);
    }

    // Set run event and instance properties
    DataProcessInstanceRunEvent dpire = processDataProcessInstanceResult(event);
    datahubJob.setDataProcessInstanceRunEvent(dpire);

    DataProcessInstanceProperties dpiProperties = getJobDataProcessInstanceProperties(event);
    datahubJob.setDataProcessInstanceProperties(dpiProperties);

    DataProcessInstanceRelationships dataProcessInstanceRelationships =
        new DataProcessInstanceRelationships();
    dataProcessInstanceRelationships.setParentTemplate(dataJobUrn);
    dataProcessInstanceRelationships.setUpstreamInstances(new UrnArray());
    datahubJob.setDataProcessInstanceRelationships(dataProcessInstanceRelationships);

    Urn dpiUrn = dataProcessInstanceUrn(event.getRun().getRunId());
    datahubJob.setDataProcessInstanceUrn(dpiUrn);

    Urn parentRunUrn = parentRunInstanceUrn(event);
    if (parentRunUrn != null && !parentRunUrn.equals(dpiUrn)) {
      dataProcessInstanceRelationships.setParentInstance(parentRunUrn);
    }
  }

  /**
   * The lookup key is lowercased with the URNs, but configured keys are taken as written, so a
   * mixed-case entry such as a Snowflake account would never match. Fall back to comparing the
   * configured keys lowercased too.
   */
  @Nullable
  private static ConnectionInstanceDetail findConnection(
      Map<String, ConnectionInstanceDetail> connections, String key, boolean lowerCase) {
    ConnectionInstanceDetail exact = connections.get(key);
    if (exact != null || !lowerCase) {
      return exact;
    }
    return connections.entrySet().stream()
        .filter(entry -> entry.getKey().toLowerCase(Locale.ROOT).equals(key))
        .map(Map.Entry::getValue)
        .findFirst()
        .orElse(null);
  }

  private static Urn dataProcessInstanceUrn(UUID runId) {
    try {
      return Urn.createFromString(URN_LI_DATA_PROCESS_INSTANCE + runId.toString());
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(
          "Unable to create dataprocess instance urn from runId " + runId, e);
    }
  }

  // A ParentRunFacet names the run this run belongs to, such as an orchestrator's DAG run or a
  // Spark application run. Every run is keyed by its OpenLineage runId, so this is the same URN
  // the parent's own events produce.
  private static Urn parentRunInstanceUrn(OpenLineage.RunEvent event) {
    if (event.getRun().getFacets() == null
        || event.getRun().getFacets().getParent() == null
        || event.getRun().getFacets().getParent().getRun() == null
        || event.getRun().getFacets().getParent().getRun().getRunId() == null) {
      return null;
    }
    return dataProcessInstanceUrn(event.getRun().getFacets().getParent().getRun().getRunId());
  }

  private static class JobNameResult {
    final String displayName;
    final String urnName;

    JobNameResult(String displayName, String urnName) {
      this.displayName = displayName;
      this.urnName = urnName;
    }
  }

  private static JobNameResult extractJobNames(
      OpenLineage.Job job, OpenLineage.RunEvent event, DatahubOpenlineageConfig datahubConf) {

    // Check if we have a MERGE INTO command
    boolean isMergeIntoCommand = job.getName().contains(MERGE_INTO_COMMAND_PATTERN);
    String tableName = null;

    // If this is a MERGE INTO command and enhanced extraction is enabled, try to extract the target
    // table name
    if (isMergeIntoCommand && datahubConf.isEnhancedMergeIntoExtraction()) {
      log.info("Detected MERGE INTO command in job: {} - using enhanced extraction", job.getName());
      tableName = extractTableNameFromMergeCommand(job, event);
    }

    // Prepare job names - one for display and one for the URN
    String jobNameForDisplay = job.getName();
    String jobNameForUrn = job.getName();

    // If this is a merge command with an identified table, include the table name
    if (isMergeIntoCommand && tableName != null && datahubConf.isEnhancedMergeIntoExtraction()) {
      // Create modified job names that include the table name
      String tablePart = tableName.replace(".", "_").replace(" ", "_").toLowerCase();
      String enhancedJobName = job.getName() + "." + tablePart;

      log.info("Modified job name for MERGE INTO: {} -> {}", job.getName(), enhancedJobName);

      // Use the enhanced name for URN
      jobNameForUrn = enhancedJobName;

      // For display name, first add the table part, then remove everything before first dot
      jobNameForDisplay = enhancedJobName;
      if (jobNameForDisplay.contains(".")) {
        jobNameForDisplay = jobNameForDisplay.substring(jobNameForDisplay.indexOf(".") + 1);
      }
    } else if (job.getName().contains(".")) {
      // Normal case - use part after the dot for display only
      jobNameForDisplay = job.getName().substring(job.getName().indexOf(".") + 1);
    }

    return new JobNameResult(jobNameForDisplay, jobNameForUrn);
  }

  private static String extractTableNameFromMergeCommand(
      OpenLineage.Job job, OpenLineage.RunEvent event) {
    String tableName;

    // Method 1: Check for table name in the SQL facet (most reliable)
    tableName = extractTableNameFromSql(job);
    if (tableName != null) {
      return tableName;
    }

    // The remaining strategies all read the run event. A JobEvent has no run, so only the
    // SQL facet above is available to it.
    if (event == null) {
      return null;
    }

    // Method 2: Look for direct table names in the outputs
    tableName = extractTableNameFromOutputs(event);
    if (tableName != null) {
      return tableName;
    }

    // Method 3: Check for table identifiers in symlinks
    tableName = extractTableNameFromSymlinks(event);
    if (tableName != null) {
      return tableName;
    }

    // Method 4: Extract table name from warehouse paths (as a last resort)
    tableName = extractTableNameFromWarehousePaths(event);
    return tableName;
  }

  private static String extractTableNameFromSql(OpenLineage.Job job) {
    if (job.getFacets() != null && job.getFacets().getSql() != null) {
      String sqlQuery = job.getFacets().getSql().getQuery();
      if (sqlQuery != null && sqlQuery.toUpperCase().contains(MERGE_INTO_SQL_PATTERN)) {
        // Extract table name from the MERGE INTO SQL statement
        String[] lines = sqlQuery.split("\n");
        for (String line : lines) {
          line = line.trim();
          if (line.toUpperCase().startsWith(MERGE_INTO_SQL_PATTERN)) {
            // Format: MERGE INTO schema.table target
            String[] parts = line.split("\\s+");
            if (parts.length >= 3) {
              String tableName = parts[2].replace("`", "").trim();
              // If there's an alias (target/t/etc.), remove it
              int spaceIndex = tableName.indexOf(' ');
              if (spaceIndex > 0) {
                tableName = tableName.substring(0, spaceIndex);
              }
              log.info("Extracted table name from SQL: {}", tableName);
              return tableName;
            }
          }
        }
      }
    }
    return null;
  }

  private static String extractTableNameFromOutputs(OpenLineage.RunEvent event) {
    if (event.getOutputs() != null) {
      for (OpenLineage.OutputDataset output : event.getOutputs()) {
        // First check if the name itself is a table name (e.g., "delta_demo.customers")
        String name = output.getName();
        if (name != null && name.contains(".") && !name.startsWith("/")) {
          log.info("Using table name directly from output dataset name: {}", name);
          return name;
        }
      }
    }
    return null;
  }

  private static String extractTableNameFromSymlinks(OpenLineage.RunEvent event) {
    if (event.getOutputs() != null) {
      for (OpenLineage.OutputDataset output : event.getOutputs()) {
        if (output.getFacets() != null && output.getFacets().getSymlinks() != null) {
          for (OpenLineage.SymlinksDatasetFacetIdentifiers symlink :
              output.getFacets().getSymlinks().getIdentifiers()) {
            if ("TABLE".equals(symlink.getType())) {
              String name = symlink.getName();
              if (name != null) {
                // Handle table/name format
                if (name.startsWith(TABLE_PREFIX)) {
                  name = name.replaceFirst(TABLE_PREFIX, "").replace("/", ".");
                }
                log.info("Extracted table name from symlink: {}", name);
                return name;
              }
            }
          }
        }
      }
    }
    return null;
  }

  private static String extractTableNameFromWarehousePaths(OpenLineage.RunEvent event) {
    if (event.getOutputs() != null) {
      for (OpenLineage.OutputDataset output : event.getOutputs()) {
        String path = output.getName();
        if (path != null && path.contains(WAREHOUSE_PATH_PATTERN)) {
          // Extract table name from warehouse path pattern /warehouse/db.name/ or similar
          if (path.contains(DB_SUFFIX)) {
            int dbIndex = path.lastIndexOf(DB_SUFFIX);
            String tablePart = path.substring(dbIndex + 4);
            // Remove trailing slashes
            tablePart = tablePart.replaceAll("/+$", "");
            // Construct the full table name including db
            int warehouseIndex = path.lastIndexOf(WAREHOUSE_PATH_PATTERN);
            if (warehouseIndex >= 0) {
              String dbPart = path.substring(warehouseIndex + 11, dbIndex);
              String tableName = dbPart + "." + tablePart;
              log.info("Extracted table name from warehouse path: {}", tableName);
              return tableName;
            }
          }
        }
      }
    }
    return null;
  }

  // Some rdd map operation generate inputs that are equal to outputs even though it doesn't come
  // from
  // the spark job. We try to handle it by checking if the job is a non-materializing RDD
  // transformation.
  // This logic might not be perfect, but it should cover most cases.
  private static boolean checkInputsEqualOutputs(
      OpenLineage.RunEvent event, OpenLineage.Job job, DatahubOpenlineageConfig datahubConf) {
    if (!datahubConf.isSpark()) {
      return false;
    }

    if (job.getFacets() == null
        || job.getFacets().getJobType() == null
        || !"RDD_JOB".equals(job.getFacets().getJobType().getJobType())) {
      return false;
    }

    if (!isNonMaterializingRddTransformation(job.getName())) {
      return false;
    }

    if (event.getInputs() == null
        || event.getOutputs() == null
        || event.getInputs().size() != event.getOutputs().size()) {
      return false;
    }

    boolean inputsEqualOutputs =
        event.getInputs().stream()
            .map(OpenLineage.Dataset::getName)
            .collect(Collectors.toSet())
            .equals(
                event.getOutputs().stream()
                    .map(OpenLineage.Dataset::getName)
                    .collect(Collectors.toSet()));

    if (inputsEqualOutputs) {
      log.info(
          "Inputs equals Outputs: {}. This is most probably because of an rdd map operation and we only process Inputs",
          inputsEqualOutputs);
    }

    return inputsEqualOutputs;
  }

  private static DataProcessInstanceProperties getJobDataProcessInstanceProperties(
      OpenLineage.RunEvent event) throws URISyntaxException {
    DataProcessInstanceProperties dpiProperties = new DataProcessInstanceProperties();
    dpiProperties.setName(event.getRun().getRunId().toString());
    AuditStamp auditStamp = new AuditStamp();
    if (event.getEventTime() != null) {
      auditStamp.setTime(event.getEventTime().toInstant().toEpochMilli());
    }
    auditStamp.setActor(Urn.createFromString(URN_LI_CORPUSER_DATAHUB));
    dpiProperties.setCreated(auditStamp);

    // Surface the OpenLineage ErrorMessageRunFacet (message / programmingLanguage / stackTrace) as
    // custom properties so FAIL/ABORT diagnostics aren't lost, alongside the run-level facets that
    // have no dedicated aspect (nominalTime, externalQuery, extractionError).
    StringMap runProperties = errorMessageProperties(event);
    runProperties.putAll(runDiagnosticProperties(event));
    if (!runProperties.isEmpty()) {
      dpiProperties.setCustomProperties(runProperties);
    }
    return dpiProperties;
  }

  // Cap stack traces so a single failed run can't bloat the aspect / MCP payload. The message and
  // programmingLanguage are small and kept verbatim; the full trace remains in the raw OL event.
  private static final int ERROR_STACK_TRACE_MAX_CHARS = 4096;

  private static StringMap errorMessageProperties(OpenLineage.RunEvent event) {
    StringMap properties = new StringMap();
    if (event.getRun() == null
        || event.getRun().getFacets() == null
        || event.getRun().getFacets().getErrorMessage() == null) {
      return properties;
    }
    OpenLineage.ErrorMessageRunFacet error = event.getRun().getFacets().getErrorMessage();
    if (error.getMessage() != null) {
      properties.put("errorMessage", error.getMessage());
    }
    if (error.getProgrammingLanguage() != null) {
      properties.put("programmingLanguage", error.getProgrammingLanguage());
    }
    if (error.getStackTrace() != null) {
      properties.put("stackTrace", truncate(error.getStackTrace(), ERROR_STACK_TRACE_MAX_CHARS));
    }
    return properties;
  }

  private static String truncate(String value, int maxChars) {
    if (value.length() <= maxChars) {
      return value;
    }
    return value.substring(0, maxChars) + "...[truncated]";
  }

  /**
   * Field names come from the event, so a name that cannot form a URN is the producer's fault.
   * UrnUtils.getUrn would report it as an unchecked RuntimeException instead.
   */
  private static Urn schemaFieldUrn(Urn datasetUrn, String fieldName) {
    String urn = "urn:li:schemaField:(" + datasetUrn + "," + fieldName + ")";
    try {
      return Urn.createFromString(urn);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(
          "Invalid column name in OpenLineage event: " + fieldName, e);
    }
  }

  public static Edge createEdge(Urn urn, ZonedDateTime eventTime) {
    Edge edge = new Edge();
    edge.setLastModified(createAuditStamp(eventTime));
    edge.setDestinationUrn(urn);
    return edge;
  }

  public static AuditStamp createAuditStamp(ZonedDateTime eventTime) {
    AuditStamp auditStamp = new AuditStamp();
    if (eventTime != null) {
      auditStamp.setTime(eventTime.toInstant().toEpochMilli());
    } else {
      auditStamp.setTime(System.currentTimeMillis());
    }
    try {
      auditStamp.setActor(Urn.createFromString(URN_LI_CORPUSER_DATAHUB));
    } catch (URISyntaxException e) {
      throw new RuntimeException("Unable to create actor urn:" + e);
    }
    return auditStamp;
  }

  private static void processJobInputs(
      DatahubJob datahubJob,
      List<OpenLineage.InputDataset> inputs,
      OpenLineage.Job job,
      ZonedDateTime eventTime,
      DatahubOpenlineageConfig datahubConf) {

    if (inputs == null) {
      return;
    }

    // Use LinkedHashSet to maintain order and remove duplicates more efficiently
    Set<OpenLineage.InputDataset> uniqueInputs = new LinkedHashSet<>(inputs);

    for (OpenLineage.InputDataset input : uniqueInputs) {
      Optional<DatasetUrn> datasetUrn = convertOpenlineageDatasetToDatasetUrn(input, datahubConf);
      if (datasetUrn.isPresent()) {
        DatahubDataset.DatahubDatasetBuilder builder = DatahubDataset.builder();
        builder.urn(datasetUrn.get());
        if (datahubConf.isMaterializeDataset()) {
          builder.schemaMetadata(getSchemaMetadata(input, datasetUrn.get()));
          // Descriptive facets are gated the same way schema is: if we are not materializing the
          // dataset we do not decorate it either.
          builder.tags(getDatasetTags(input));
          builder.ownership(getDatasetOwnership(input));
          builder.properties(getDatasetProperties(input));
          builder.documentation(getDatasetDocumentation(input, eventTime));
          DatasetProfile inputProfile = getDatasetProfile(input, eventTime);
          if (inputProfile != null) {
            builder.profile(inputProfile);
          }
        }
        if (datahubConf.isCaptureColumnLevelLineage()) {
          UpstreamLineage upstreamLineage = getFineGrainedLineage(input, datahubConf, job);
          if (upstreamLineage != null) {
            builder.lineage(upstreamLineage);
          }
        }
        datahubJob.getInSet().add(builder.build());
      }
    }
  }

  private static void processJobOutputs(
      DatahubJob datahubJob,
      List<OpenLineage.OutputDataset> outputs,
      OpenLineage.Job job,
      ZonedDateTime eventTime,
      DatahubOpenlineageConfig datahubConf) {

    if (outputs == null) {
      return;
    }

    // Use LinkedHashSet to maintain order and remove duplicates more efficiently
    Set<OpenLineage.OutputDataset> uniqueOutputs = new LinkedHashSet<>(outputs);

    for (OpenLineage.OutputDataset output : uniqueOutputs) {
      Optional<DatasetUrn> datasetUrn = convertOpenlineageDatasetToDatasetUrn(output, datahubConf);
      if (datasetUrn.isPresent()) {
        DatahubDataset.DatahubDatasetBuilder builder = DatahubDataset.builder();
        builder.urn(datasetUrn.get());
        if (datahubConf.isMaterializeDataset()) {
          builder.schemaMetadata(getSchemaMetadata(output, datasetUrn.get()));
          builder.tags(getDatasetTags(output));
          builder.ownership(getDatasetOwnership(output));
          builder.properties(getDatasetProperties(output));
          builder.documentation(getDatasetDocumentation(output, eventTime));
          DatasetProfile outputProfile = getDatasetProfile(output, eventTime);
          if (outputProfile != null) {
            builder.profile(outputProfile);
          }
          // Only outputs get an Operation: it records what this run wrote.
          Operation operation = getOperation(output, eventTime);
          if (operation != null) {
            builder.operation(operation);
          }
        }
        if (datahubConf.isCaptureColumnLevelLineage()) {
          UpstreamLineage upstreamLineage = getFineGrainedLineage(output, datahubConf, job);
          if (upstreamLineage != null) {
            builder.lineage(upstreamLineage);
          }
        }
        datahubJob.getOutSet().add(builder.build());
      }
    }
  }

  private static DataProcessInstanceRunEvent processDataProcessInstanceResult(
      OpenLineage.RunEvent event) {
    // OTHER events (and events with no eventType) are supplementary-metadata events, not run-state
    // transitions. They have no valid DataProcessRunStatus/RunResultType, so emit no run-event MCP
    // rather than a RunResultType.$UNKNOWN aspect that the downstream validator rejects — which
    // would
    // otherwise be a silent drop (HTTP 200, aspect discarded). A missing eventType previously NPE'd
    // on the switch below.
    if (event.getEventType() == null) {
      return null;
    }

    DataProcessInstanceRunEvent dpire = new DataProcessInstanceRunEvent();

    DataProcessInstanceRunResult result = new DataProcessInstanceRunResult();
    switch (event.getEventType()) {
      case COMPLETE:
        dpire.setStatus(DataProcessRunStatus.COMPLETE);
        result.setType(RunResultType.SUCCESS);
        result.setNativeResultType(event.getEventType().toString());
        if (event.getEventTime() != null) {
          dpire.setTimestampMillis(event.getEventTime().toInstant().toEpochMilli());
        }
        dpire.setResult(result);
        break;
      case FAIL:
      case ABORT:
        dpire.setStatus(DataProcessRunStatus.COMPLETE);
        result.setType(RunResultType.FAILURE);
        result.setNativeResultType(event.getEventType().toString());
        if (event.getEventTime() != null) {
          dpire.setTimestampMillis(event.getEventTime().toInstant().toEpochMilli());
        }
        dpire.setResult(result);
        break;
      case START:
      case RUNNING:
        dpire.setStatus(DataProcessRunStatus.STARTED);
        // result.setNativeResultType(event.getEventType().toString());
        if (event.getEventTime() != null) {
          dpire.setTimestampMillis(event.getEventTime().toInstant().toEpochMilli());
        }
        break;
      case OTHER:
      default:
        // Not a run-state transition — no run-event aspect to emit.
        return null;
    }
    return dpire;
  }

  public static String getFlowName(String jobName, String flowName) {
    String[] nameSplit = jobName.split("\\.");
    if (flowName != null) {
      return flowName;
    } else {
      return nameSplit[0];
    }
  }

  public static DataFlowUrn getFlowUrn(
      String namespace,
      String jobName,
      String processingEngine,
      URI producer,
      DatahubOpenlineageConfig datahubOpenlineageConfig) {
    String producerName = null;
    if (producer != null) {
      producerName = producer.toString();
    }

    String orchestrator =
        getOrchestrator(processingEngine, producerName, datahubOpenlineageConfig.getOrchestrator());
    String flowName = datahubOpenlineageConfig.getPipelineName();
    if (datahubOpenlineageConfig.getPlatformInstance() != null) {
      namespace = datahubOpenlineageConfig.getPlatformInstance();
    }
    return (new DataFlowUrn(orchestrator, getFlowName(jobName, flowName), namespace));
  }

  public static DataFlowInfo convertRunEventToDataFlowInfo(
      OpenLineage.RunEvent event, String flowName) {
    DataFlowInfo dataFlowInfo = new DataFlowInfo();
    dataFlowInfo.setName(getFlowName(event.getJob().getName(), flowName));
    return dataFlowInfo;
  }

  private static String getOrchestrator(
      String processingEngine, String producer, String orchestratorConfig) {
    // If orchestrator is configured, use it with highest priority
    if (orchestratorConfig != null && !orchestratorConfig.isEmpty()) {
      return orchestratorConfig;
    }

    String regex = "https://github.com/OpenLineage/OpenLineage/.*/(.*)$";
    Pattern pattern = Pattern.compile(regex, Pattern.MULTILINE);
    String orchestrator = null;
    if (processingEngine != null) {
      orchestrator = processingEngine.toLowerCase();
    } else if (producer != null) {
      Matcher matcher = pattern.matcher(producer);
      if ((matcher.matches()) && ((matcher.groupCount() == 1))) {
        orchestrator = matcher.group(1);
      } else if (producer.startsWith("https://github.com/apache/airflow/")) {
        orchestrator = "airflow";
      } else if (producer.startsWith("https://github.com/trinodb/trino/")) {
        orchestrator = "trino";
      }
    }
    if (orchestrator == null) {
      throw new IllegalArgumentException(
          "Unable to determine orchestrator from producer " + producer);
    }
    return orchestrator;
  }

  // OpenLineage field types are free-form strings and vary by producer: case (Spark lowercase
  // vs Trino/JDBC uppercase), synonyms (int/integer/bigint), and parameter/element suffixes
  // (varchar(255), decimal(10,2), array<string>, struct<...>). Reduce one to a lowercase base
  // token so equivalent types resolve identically everywhere the type string is interpreted.
  private static String baseTypeToken(String rawType) {
    if (rawType == null) {
      return "";
    }
    String base = rawType.trim().toLowerCase(Locale.ROOT);
    int cut = base.length();
    int paren = base.indexOf('(');
    int angle = base.indexOf('<');
    if (paren >= 0) {
      cut = Math.min(cut, paren);
    }
    if (angle >= 0) {
      cut = Math.min(cut, angle);
    }
    return base.substring(0, cut).trim();
  }

  // Canonical [type=...] token for a v2 fieldPath. field-path-spec-v2 expects a small, Avro-shaped
  // vocabulary, so producer-specific spellings are folded onto one name per family: a Trino
  // varchar(255) and a Spark string must yield the same path or column-level lineage between them
  // will not join. Types with no Avro counterpart (decimal, date, timestamp) keep their base token.
  private static String canonicalV2TypeToken(String rawType) {
    String base = baseTypeToken(rawType);
    switch (base) {
      case "varchar":
      case "char":
      case "nvarchar":
      case "nchar":
      case "character":
      case "varying":
      case "text":
      case "uuid":
        return "string";
      case "integer":
      case "smallint":
      case "tinyint":
      case "short":
      case "byte":
        return "int";
      case "bigint":
        return "long";
      case "real":
        return "float";
      case "numeric":
      case "number":
      case "money":
        return "decimal";
      case "bool":
        return "boolean";
      case "varbinary":
      case "binary":
      case "blob":
        return "bytes";
      case "record":
      case "row":
        return "struct";
      case "list":
        return "array";
      case "uniontype":
        return "union";
      case "timestamp_ntz":
      case "timestamp_tz":
      case "timestamptz":
      case "datetime":
        return "timestamp";
      case "":
        return "unknown";
      default:
        return base;
    }
  }

  public static SchemaFieldDataType.Type convertOlFieldTypeToDHFieldType(
      String openLineageFieldType) {
    if (openLineageFieldType == null) {
      return SchemaFieldDataType.Type.create(new NullType());
    }
    switch (baseTypeToken(openLineageFieldType)) {
      case "string":
      case "varchar":
      case "char":
      case "nvarchar":
      case "nchar":
      case "character":
      case "varying":
      case "text":
      case "uuid":
        return SchemaFieldDataType.Type.create(new StringType());
      case "int":
      case "integer":
      case "long":
      case "bigint":
      case "smallint":
      case "tinyint":
      case "short":
      case "byte":
      case "double":
      case "float":
      case "decimal":
      case "numeric":
      case "number":
      case "real":
      case "money":
        return SchemaFieldDataType.Type.create(new NumberType());
      case "boolean":
      case "bool":
        return SchemaFieldDataType.Type.create(new BooleanType());
      case "date":
        return SchemaFieldDataType.Type.create(new DateType());
      case "timestamp":
      case "timestamp_ntz":
      case "timestamp_tz":
      case "timestamptz":
      case "datetime":
      case "time":
        return SchemaFieldDataType.Type.create(new TimeType());
      case "binary":
      case "varbinary":
      case "bytes":
      case "blob":
        return SchemaFieldDataType.Type.create(new BytesType());
      case "array":
      case "list":
        return SchemaFieldDataType.Type.create(new ArrayType());
      case "map":
        return SchemaFieldDataType.Type.create(new MapType());
      case "struct":
      case "record":
      case "row":
        return SchemaFieldDataType.Type.create(new MapType());
      case "union":
      case "uniontype":
        return SchemaFieldDataType.Type.create(new UnionType());
      case "enum":
        return SchemaFieldDataType.Type.create(new EnumType());
      default:
        return SchemaFieldDataType.Type.create(new NullType());
    }
  }

  // The row/record itself is the enclosing struct in DataHub's v2 fieldPath encoding.
  private static final String V2_SCHEMA_ROOT = "[version=2.0].[type=struct]";

  // Build DataHub v2 fieldPaths for a (possibly nested) OpenLineage schema field, recursing into
  // children. Container types (struct/array/map/union) are emitted as [type=...] tokens ahead of
  // the
  // field name, matching docs/advanced/field-path-spec-v2.md (e.g. array-of-struct ->
  // [type=array].[type=struct].<name>). Callers downgrade these to simple dotted paths unless the
  // schema actually needs v2 (see schemaRequiresV2).
  //
  // The simple dotted path is built alongside the v2 one (simplePaths is index-aligned with
  // schemaFieldArray) rather than parsed back out of it afterwards: field names and producer type
  // strings may themselves contain '.', '[' or ']' (e.g. col[usd], com.example.color), so no
  // tokenizer can reliably separate them from the [type=...] tokens.
  private static void addSchemaFieldRecursively(
      OpenLineage.SchemaDatasetFacetFields field,
      String parentPath,
      String parentSimplePath,
      SchemaFieldArray schemaFieldArray,
      List<String> simplePaths) {
    StringBuilder path = new StringBuilder(parentPath);
    for (String token : v2TypeTokens(field)) {
      path.append(".").append(token);
    }
    path.append(".").append(field.getName());
    String fieldPath = path.toString();
    String simplePath =
        parentSimplePath.isEmpty() ? field.getName() : parentSimplePath + "." + field.getName();

    SchemaField schemaField = new SchemaField();
    schemaField.setFieldPath(fieldPath);
    schemaField.setNativeDataType(field.getType() == null ? "" : field.getType());
    schemaField.setType(
        new SchemaFieldDataType().setType(convertOlFieldTypeToDHFieldType(field.getType())));
    schemaFieldArray.add(schemaField);
    simplePaths.add(simplePath);

    if (field.getFields() != null) {
      for (OpenLineage.SchemaDatasetFacetFields child : field.getFields()) {
        addSchemaFieldRecursively(child, fieldPath, simplePath, schemaFieldArray, simplePaths);
      }
    }
  }

  // Ordered v2 [type=...] tokens for a field's declared type. Nested struct children (getFields())
  // imply a struct element for array/map containers; otherwise the element/value type is parsed
  // from
  // a parameterized type string (e.g. array<string>, map<string,long>) when the producer supplies
  // one.
  private static List<String> v2TypeTokens(OpenLineage.SchemaDatasetFacetFields field) {
    String rawType = field.getType() == null ? "" : field.getType().trim();
    boolean hasChildren = field.getFields() != null && !field.getFields().isEmpty();
    List<String> tokens = new ArrayList<>();
    appendV2TypeTokens(rawType, hasChildren, tokens);
    return tokens;
  }

  private static void appendV2TypeTokens(String rawType, boolean hasChildren, List<String> tokens) {
    String canonical = canonicalV2TypeToken(rawType);
    switch (canonical) {
      case "array":
        tokens.add("[type=array]");
        appendElementTokens(rawType, hasChildren, 0, tokens);
        break;
      case "map":
        tokens.add("[type=map]");
        appendElementTokens(rawType, hasChildren, 1, tokens);
        break;
      case "union":
        tokens.add("[type=union]");
        break;
      case "struct":
        tokens.add("[type=struct]");
        break;
      default:
        // Children always describe a struct, whatever the producer called the type.
        tokens.add(hasChildren ? "[type=struct]" : "[type=" + canonical + "]");
    }
  }

  // Tokens for a container's element type: "struct" when nested children are present, otherwise
  // the type parsed from the angle-bracket parameter at the given index (0 = array element / map
  // key, 1 = map value). Expanded recursively so a nested container keeps its whole chain --
  // field-path-spec-v2 encodes array<array<long>> as [type=array].[type=array].[type=long], not a
  // single collapsed element token. Falls back to "unknown" when the producer gives no element
  // type.
  private static void appendElementTokens(
      String rawType, boolean hasChildren, int index, List<String> tokens) {
    if (hasChildren) {
      tokens.add("[type=struct]");
      return;
    }
    int open = rawType.indexOf('<');
    int close = rawType.lastIndexOf('>');
    if (open >= 0 && close > open) {
      List<String> params = splitTopLevelParams(rawType.substring(open + 1, close));
      if (index < params.size()) {
        appendV2TypeTokens(params.get(index), false, tokens);
        return;
      }
    }
    tokens.add("[type=unknown]");
  }

  // Split a container's angle-bracket payload on its top-level commas only. A naive split(",")
  // also cuts inside parameters and nested generics, turning map<string,decimal(10,2)> into the
  // bogus element type "decimal(10".
  private static List<String> splitTopLevelParams(String params) {
    List<String> out = new ArrayList<>();
    int depth = 0;
    int start = 0;
    for (int i = 0; i < params.length(); i++) {
      char c = params.charAt(i);
      if (c == '<' || c == '(') {
        depth++;
      } else if (c == '>' || c == ')') {
        depth--;
      } else if (c == ',' && depth == 0) {
        out.add(params.substring(start, i));
        start = i + 1;
      }
    }
    out.add(params.substring(start));
    return out;
  }

  // v2 is only required when array or union types are present; every other schema (including nested
  // structs) is representable with simple dotted paths. Mirrors DataHub's ingestion convention
  // (metadata-ingestion sql_utils.schema_requires_v2).
  private static boolean schemaRequiresV2(SchemaFieldArray fields) {
    for (SchemaField field : fields) {
      if (field.getFieldPath().contains("[type=array]")
          || field.getFieldPath().contains("[type=union]")) {
        return true;
      }
    }
    return false;
  }

  /**
   * Builds an {@link Operation} from an output dataset's {@code outputStatistics} and {@code
   * lifecycleStateChange} facets. Operation is a timeseries aspect, so each run appends a point
   * rather than overwriting — this is what gives a dataset a write history and a freshness signal
   * from OpenLineage alone.
   */
  private static Operation getOperation(OpenLineage.OutputDataset output, ZonedDateTime eventTime) {
    return getOperation(
        output.getOutputFacets() == null ? null : output.getOutputFacets().getOutputStatistics(),
        output.getFacets() == null ? null : output.getFacets().getLifecycleStateChange(),
        eventTime);
  }

  /**
   * A DatasetEvent has no output statistics, but a {@code lifecycleStateChange} facet on it still
   * records a CREATE, DROP or ALTER that the dataset's write history should show.
   */
  private static Operation getOperation(OpenLineage.Dataset dataset, ZonedDateTime eventTime) {
    return getOperation(
        null,
        dataset.getFacets() == null ? null : dataset.getFacets().getLifecycleStateChange(),
        eventTime);
  }

  private static Operation getOperation(
      OpenLineage.OutputStatisticsOutputDatasetFacet statistics,
      OpenLineage.LifecycleStateChangeDatasetFacet lifecycle,
      ZonedDateTime eventTime) {
    if (statistics == null && lifecycle == null) {
      return null;
    }

    long timestamp =
        eventTime == null ? System.currentTimeMillis() : eventTime.toInstant().toEpochMilli();
    Operation operation = new Operation();
    operation.setTimestampMillis(timestamp);
    operation.setLastUpdatedTimestamp(timestamp);
    operation.setActor(UrnUtils.getUrn(URN_LI_CORPUSER_DATAHUB));
    if (lifecycle == null) {
      // Statistics without a lifecycle facet only tell us the run wrote to the dataset. UPDATE is
      // the least surprising reading of that and still feeds the freshness signal.
      operation.setOperationType(OperationType.UPDATE);
    } else {
      operation.setOperationType(mapLifecycleToOperationType(lifecycle.getLifecycleStateChange()));
    }

    if (statistics != null && statistics.getRowCount() != null) {
      operation.setNumAffectedRows(statistics.getRowCount());
    }

    StringMap operationProperties = new StringMap();
    if (lifecycle != null && lifecycle.getLifecycleStateChange() != null) {
      // TRUNCATE and OVERWRITE collapse onto DELETE and UPDATE, so keep the original word.
      // It goes here rather than in customOperationType, which the model documents as belonging
      // to operationType CUSTOM and which consumers may therefore ignore for other types.
      operationProperties.put(
          LIFECYCLE_STATE_CHANGE_KEY, lifecycle.getLifecycleStateChange().name());
    }
    if (statistics != null) {
      if (statistics.getSize() != null) {
        operationProperties.put("sizeInBytes", String.valueOf(statistics.getSize()));
      }
      if (statistics.getFileCount() != null) {
        operationProperties.put("fileCount", String.valueOf(statistics.getFileCount()));
      }
    }
    if (!operationProperties.isEmpty()) {
      operation.setCustomProperties(operationProperties);
    }
    return operation;
  }

  /**
   * OpenLineage's lifecycle vocabulary is wider than DataHub's {@link OperationType}. TRUNCATE and
   * OVERWRITE have no direct equivalent, so they map to the closest type and keep their original
   * name in {@code customOperationType} via the caller.
   */
  private static OperationType mapLifecycleToOperationType(
      OpenLineage.LifecycleStateChangeDatasetFacet.LifecycleStateChange lifecycle) {
    if (lifecycle == null) {
      return OperationType.UPDATE;
    }
    switch (lifecycle) {
      case CREATE:
        return OperationType.CREATE;
      case DROP:
        return OperationType.DROP;
      case TRUNCATE:
        return OperationType.DELETE;
      case ALTER:
      case RENAME:
        return OperationType.ALTER;
      case OVERWRITE:
      default:
        return OperationType.UPDATE;
    }
  }

  /**
   * Builds a {@link DatasetProfile} from the {@code dataQualityMetrics} facet. The spec defines it
   * as an input facet ({@code inputs[].inputFacets}), where producers such as Spark and Airflow
   * send it; the older dataset-facet location is still read when the input facet is absent. Only
   * the metrics DataHub models are carried across; producer-specific ones in {@code
   * additionalProperties} are left alone rather than being flattened into a shape they do not fit.
   */
  private static DatasetProfile getDatasetProfile(
      OpenLineage.Dataset dataset, ZonedDateTime eventTime) {
    DatasetFieldProfileArray fieldProfiles = new DatasetFieldProfileArray();
    Long rowCount;
    Long bytes;
    OpenLineage.DataQualityMetricsInputDatasetFacet inputMetrics =
        dataset instanceof OpenLineage.InputDataset input && input.getInputFacets() != null
            ? input.getInputFacets().getDataQualityMetrics()
            : null;
    if (inputMetrics != null) {
      rowCount = inputMetrics.getRowCount();
      bytes = inputMetrics.getBytes();
      if (inputMetrics.getColumnMetrics() != null
          && inputMetrics.getColumnMetrics().getAdditionalProperties() != null) {
        inputMetrics
            .getColumnMetrics()
            .getAdditionalProperties()
            .forEach(
                (fieldName, column) -> {
                  if (column != null) {
                    addFieldProfile(
                        fieldProfiles,
                        fieldName,
                        column.getNullCount(),
                        column.getDistinctCount(),
                        column.getMin(),
                        column.getMax());
                  }
                });
      }
    } else if (dataset.getFacets() != null && dataset.getFacets().getDataQualityMetrics() != null) {
      OpenLineage.DataQualityMetricsDatasetFacet metrics =
          dataset.getFacets().getDataQualityMetrics();
      rowCount = metrics.getRowCount();
      bytes = metrics.getBytes();
      if (metrics.getColumnMetrics() != null
          && metrics.getColumnMetrics().getAdditionalProperties() != null) {
        metrics
            .getColumnMetrics()
            .getAdditionalProperties()
            .forEach(
                (fieldName, column) -> {
                  if (column != null) {
                    addFieldProfile(
                        fieldProfiles,
                        fieldName,
                        column.getNullCount(),
                        column.getDistinctCount(),
                        column.getMin(),
                        column.getMax());
                  }
                });
      }
    } else {
      return null;
    }

    DatasetProfile profile = new DatasetProfile();
    profile.setTimestampMillis(
        eventTime == null ? System.currentTimeMillis() : eventTime.toInstant().toEpochMilli());
    if (rowCount != null) {
      profile.setRowCount(rowCount);
    }
    if (bytes != null) {
      profile.setSizeInBytes(bytes);
    }
    if (!fieldProfiles.isEmpty()) {
      profile.setFieldProfiles(fieldProfiles);
    }
    if (!profile.hasRowCount() && !profile.hasSizeInBytes() && !profile.hasFieldProfiles()) {
      return null;
    }
    return profile;
  }

  private static void addFieldProfile(
      DatasetFieldProfileArray fieldProfiles,
      String fieldName,
      @Nullable Long nullCount,
      @Nullable Long distinctCount,
      @Nullable Double min,
      @Nullable Double max) {
    DatasetFieldProfile fieldProfile = new DatasetFieldProfile();
    fieldProfile.setFieldPath(fieldName);
    if (nullCount != null) {
      fieldProfile.setNullCount(nullCount);
    }
    if (distinctCount != null) {
      fieldProfile.setUniqueCount(distinctCount);
    }
    // DataHub stores min/max as strings so they can hold any column type.
    if (min != null) {
      fieldProfile.setMin(String.valueOf(min));
    }
    if (max != null) {
      fieldProfile.setMax(String.valueOf(max));
    }
    fieldProfiles.add(fieldProfile);
  }

  /** Maps the dataset-level {@code tags} facet onto DataHub {@code GlobalTags}. */
  private static GlobalTags getDatasetTags(OpenLineage.Dataset dataset) {
    if (dataset.getFacets() == null
        || dataset.getFacets().getTags() == null
        || dataset.getFacets().getTags().getTags() == null) {
      return null;
    }
    TagAssociationArray tagAssociations = new TagAssociationArray();
    for (OpenLineage.TagsDatasetFacetFields tag : dataset.getFacets().getTags().getTags()) {
      if (tag.getKey() == null || tag.getKey().trim().isEmpty()) {
        continue;
      }
      // Same key:value convention the job-level TagsJobFacet mapping uses.
      // Trim both halves so a producer's stray whitespace cannot publish a different tag here
      // than the job-level mapper produces for the same key.
      String key = tag.getKey().trim();
      String value = tag.getValue() == null ? null : tag.getValue().trim();
      String name = (value == null || value.isEmpty()) ? key : key + ":" + value;
      try {
        tagAssociations.add(
            new TagAssociation().setTag(TagUrn.createFromString("urn:li:tag:" + name)));
      } catch (URISyntaxException e) {
        log.warn("Unable to create tag urn for dataset tag: {}", name);
      }
    }
    if (tagAssociations.isEmpty()) {
      return null;
    }
    return new GlobalTags().setTags(tagAssociations);
  }

  /** Maps the dataset-level {@code ownership} facet onto a DataHub {@code Ownership} aspect. */
  private static Ownership getDatasetOwnership(OpenLineage.Dataset dataset) {
    if (dataset.getFacets() == null
        || dataset.getFacets().getOwnership() == null
        || dataset.getFacets().getOwnership().getOwners() == null) {
      return null;
    }
    OwnerArray owners = new OwnerArray();
    for (OpenLineage.OwnershipDatasetFacetOwners ownerFacet :
        dataset.getFacets().getOwnership().getOwners()) {
      if (ownerFacet.getName() == null || ownerFacet.getName().trim().isEmpty()) {
        continue;
      }
      try {
        Owner owner = new Owner();
        owner.setOwner(Urn.createFromString(URN_LI_CORPUSER + ownerFacet.getName().trim()));
        owner.setType(mapOwnershipType(ownerFacet.getType()));
        OwnershipSource source = new OwnershipSource();
        source.setType(OwnershipSourceType.SERVICE);
        owner.setSource(source);
        owners.add(owner);
      } catch (URISyntaxException e) {
        log.warn("Unable to create owner urn for dataset owner: {}", ownerFacet.getName());
      }
    }
    if (owners.isEmpty()) {
      return null;
    }
    Ownership ownership = new Ownership();
    ownership.setOwners(owners);
    ownership.setLastModified(createAuditStamp(null));
    return ownership;
  }

  /**
   * The {@code documentation} facet as an attributed entry of the dataset's documentation aspect.
   * It is not written as the description: connectors write the whole {@code DatasetProperties}
   * aspect on every run, so the two descriptions would keep replacing each other.
   */
  @Nullable
  private static DocumentationAssociation getDatasetDocumentation(
      OpenLineage.Dataset dataset, @Nullable ZonedDateTime eventTime) {
    if (dataset.getFacets() == null
        || dataset.getFacets().getDocumentation() == null
        || dataset.getFacets().getDocumentation().getDescription() == null
        || dataset.getFacets().getDocumentation().getDescription().isBlank()) {
      return null;
    }
    AuditStamp stamp = createAuditStamp(eventTime);
    return new DocumentationAssociation()
        .setDocumentation(dataset.getFacets().getDocumentation().getDescription())
        .setAttribution(
            new MetadataAttribution()
                .setTime(stamp.getTime())
                .setActor(stamp.getActor())
                .setSource(UrnUtils.getUrn(OPENLINEAGE_DOCUMENTATION_SOURCE)));
  }

  /**
   * Collects the descriptive dataset facets DataHub has no dedicated aspect for — {@code storage},
   * {@code datasetType} and {@code version} — into {@code DatasetProperties} custom properties.
   */
  private static DatasetProperties getDatasetProperties(OpenLineage.Dataset dataset) {
    if (dataset.getFacets() == null) {
      return null;
    }
    OpenLineage.DatasetFacets facets = dataset.getFacets();
    DatasetProperties properties = new DatasetProperties();
    boolean populated = false;

    StringMap customProperties = new StringMap();
    if (facets.getStorage() != null) {
      if (facets.getStorage().getStorageLayer() != null) {
        customProperties.put(STORAGE_LAYER_KEY, facets.getStorage().getStorageLayer());
      }
      if (facets.getStorage().getFileFormat() != null) {
        customProperties.put(FILE_FORMAT_KEY, facets.getStorage().getFileFormat());
      }
    }
    if (facets.getDatasetType() != null) {
      if (facets.getDatasetType().getDatasetType() != null) {
        customProperties.put(DATASET_TYPE_KEY, facets.getDatasetType().getDatasetType());
      }
      if (facets.getDatasetType().getSubType() != null) {
        customProperties.put(DATASET_SUB_TYPE_KEY, facets.getDatasetType().getSubType());
      }
    }
    if (facets.getVersion() != null && facets.getVersion().getDatasetVersion() != null) {
      customProperties.put(DATASET_VERSION_KEY, facets.getVersion().getDatasetVersion());
    }
    if (!customProperties.isEmpty()) {
      properties.setCustomProperties(customProperties);
      populated = true;
    }
    return populated ? properties : null;
  }

  /**
   * Run-level diagnostics that have no dedicated DataHub aspect. {@code nominalTime} distinguishes
   * a backfill from a scheduled run, {@code externalQuery} is the join key back to the warehouse's
   * own query history, and {@code extractionError} is the producer reporting that its own output is
   * incomplete.
   */
  private static StringMap runDiagnosticProperties(OpenLineage.RunEvent event) {
    StringMap properties = new StringMap();
    if (event.getRun() == null || event.getRun().getFacets() == null) {
      return properties;
    }
    OpenLineage.RunFacets facets = event.getRun().getFacets();

    if (facets.getNominalTime() != null) {
      if (facets.getNominalTime().getNominalStartTime() != null) {
        properties.put(
            NOMINAL_START_TIME_KEY, facets.getNominalTime().getNominalStartTime().toString());
      }
      if (facets.getNominalTime().getNominalEndTime() != null) {
        properties.put(
            NOMINAL_END_TIME_KEY, facets.getNominalTime().getNominalEndTime().toString());
      }
    }

    if (facets.getExternalQuery() != null) {
      if (facets.getExternalQuery().getExternalQueryId() != null) {
        properties.put(EXTERNAL_QUERY_ID_KEY, facets.getExternalQuery().getExternalQueryId());
      }
      if (facets.getExternalQuery().getSource() != null) {
        properties.put(EXTERNAL_QUERY_SOURCE_KEY, facets.getExternalQuery().getSource());
      }
    }

    if (facets.getExtractionError() != null) {
      OpenLineage.ExtractionErrorRunFacet extractionError = facets.getExtractionError();
      if (extractionError.getTotalTasks() != null) {
        properties.put(
            EXTRACTION_ERROR_TOTAL_TASKS_KEY, String.valueOf(extractionError.getTotalTasks()));
      }
      if (extractionError.getFailedTasks() != null) {
        properties.put(
            EXTRACTION_ERROR_FAILED_TASKS_KEY, String.valueOf(extractionError.getFailedTasks()));
      }
      if (extractionError.getErrors() != null && !extractionError.getErrors().isEmpty()) {
        String messages =
            extractionError.getErrors().stream()
                .map(OpenLineage.ExtractionErrorRunFacetErrors::getErrorMessage)
                .filter(Objects::nonNull)
                .collect(Collectors.joining("; "));
        if (!messages.isEmpty()) {
          properties.put(EXTRACTION_ERROR_MESSAGES_KEY, truncate(messages));
        }
      }
      // The producer is telling us its own lineage is incomplete. That must not be silent, or a
      // partial graph looks identical to a complete one.
      log.warn(
          "OpenLineage producer reported extraction errors for job '{}': {} of {} tasks failed",
          event.getJob() == null ? "unknown" : event.getJob().getName(),
          extractionError.getFailedTasks(),
          extractionError.getTotalTasks());
    }
    return properties;
  }

  private static String truncate(String value) {
    return value.length() <= EXTRACTION_ERROR_MESSAGE_CAP
        ? value
        : value.substring(0, EXTRACTION_ERROR_MESSAGE_CAP) + "...[truncated]";
  }

  /**
   * Turns the {@code sourceCodeLocation} job facet into an {@code InstitutionalMemory} link, which
   * is where DataHub keeps "go and read the code that produced this".
   */
  private static InstitutionalMemory getSourceCodeLocation(
      OpenLineage.Job job, ZonedDateTime eventTime) {
    if (job == null || job.getFacets() == null || job.getFacets().getSourceCodeLocation() == null) {
      return null;
    }
    OpenLineage.SourceCodeLocationJobFacet location = job.getFacets().getSourceCodeLocation();
    String url = location.getUrl() != null ? location.getUrl().toString() : location.getRepoUrl();
    if (url == null || url.trim().isEmpty()) {
      return null;
    }

    StringBuilder description = new StringBuilder("Source code location");
    if (location.getBranch() != null) {
      description.append(" (branch ").append(location.getBranch()).append(")");
    } else if (location.getTag() != null) {
      description.append(" (tag ").append(location.getTag()).append(")");
    }

    InstitutionalMemoryMetadata element = new InstitutionalMemoryMetadata();
    try {
      element.setUrl(new Url(url));
    } catch (IllegalArgumentException e) {
      log.warn("Unable to record source code location '{}': {}", url, e.getMessage());
      return null;
    }
    element.setDescription(description.toString());
    element.setCreateStamp(createAuditStamp(eventTime));

    InstitutionalMemoryMetadataArray elements = new InstitutionalMemoryMetadataArray();
    elements.add(element);
    return new InstitutionalMemory().setElements(elements);
  }

  /**
   * JobTypeJobFacet describes the task (BATCH vs STREAMING, and which integration emitted it), so
   * it belongs on the DataJob rather than the parent DataFlow. It was previously read only to
   * detect RDD_JOB and then discarded.
   */
  private static StringMap jobTypeProperties(OpenLineage.Job job) {
    StringMap properties = new StringMap();
    if (job == null || job.getFacets() == null || job.getFacets().getJobType() == null) {
      return properties;
    }
    OpenLineage.JobTypeJobFacet jobType = job.getFacets().getJobType();
    if (jobType.getProcessingType() != null) {
      properties.put(JOB_PROCESSING_TYPE_KEY, jobType.getProcessingType());
    }
    if (jobType.getIntegration() != null) {
      properties.put(JOB_INTEGRATION_KEY, jobType.getIntegration());
    }
    if (jobType.getJobType() != null) {
      properties.put(JOB_TYPE_KEY, jobType.getJobType());
    }
    return properties;
  }

  /**
   * Names the orchestrator for a RunEvent: the {@code processing_engine} run facet when the
   * producer sends one, and otherwise {@code jobType.integration}, which dbt, Flink and other
   * producers send instead. Without the fallback those producers reach getOrchestrator with nothing
   * but a producer URI it does not recognise, and the whole event is rejected.
   *
   * <p>Both places that build a DataFlow URN for a run go through this, because they have to agree:
   * if they disagreed, a job's DataJobInfo would point at a different DataFlow than the job itself.
   */
  private static String runProcessingEngine(OpenLineage.RunEvent event) {
    if (event.getRun() != null
        && event.getRun().getFacets() != null
        && event.getRun().getFacets().getProcessing_engine() != null
        && event.getRun().getFacets().getProcessing_engine().getName() != null) {
      return event.getRun().getFacets().getProcessing_engine().getName();
    }
    return jobIntegration(event.getJob());
  }

  /**
   * A JobEvent has no run, so it cannot carry the {@code processing_engine} run facet the RunEvent
   * path reads to name the orchestrator. {@code jobType.integration} names the same thing from the
   * job side -- SPARK, AIRFLOW, DBT -- so it stands in. Without it the orchestrator falls back to
   * the producer-URI heuristics, and a JobEvent and a RunEvent describing the same job land under
   * different DataFlow URNs; a producer the heuristics do not recognise is rejected outright.
   */
  private static String jobIntegration(OpenLineage.Job job) {
    if (job == null || job.getFacets() == null || job.getFacets().getJobType() == null) {
      return null;
    }
    return job.getFacets().getJobType().getIntegration();
  }

  /**
   * Converts an OpenLineage {@code JobEvent} — job metadata and dataset edges with no run attached
   * — into a {@link DatahubJob}. This is the spec's static-lineage path: a producer describing what
   * a job reads and writes without having just executed it. No DataProcessInstance is produced,
   * because there is no run to represent.
   */
  public static DatahubJob convertJobEventToJob(
      OpenLineage.JobEvent event, DatahubOpenlineageConfig datahubConf) throws URISyntaxException {
    if (event.getJob() == null) {
      throw new IllegalArgumentException("OpenLineage JobEvent carries no job");
    }
    OpenLineage.Job job = event.getJob();
    DatahubJob.DatahubJobBuilder jobBuilder = DatahubJob.builder();

    if (event.getEventTime() != null) {
      jobBuilder.eventTime(event.getEventTime().toInstant().toEpochMilli());
    }

    DataFlowUrn dataFlowUrn =
        getFlowUrn(
            job.getNamespace(),
            job.getName(),
            jobIntegration(job),
            event.getProducer(),
            datahubConf);
    jobBuilder.flowUrn(dataFlowUrn);

    DataFlowInfo dataFlowInfo = new DataFlowInfo();
    dataFlowInfo.setName(getFlowName(job.getName(), datahubConf.getPipelineName()));
    jobBuilder.dataFlowInfo(dataFlowInfo);
    jobBuilder.patchInfoAspects(true);
    applyJobFacets(jobBuilder, dataFlowUrn, job, event.getEventTime(), datahubConf);

    DatahubJob datahubJob = jobBuilder.build();

    DataJobInfo jobInfo = new DataJobInfo();
    // Mirror the RunEvent path so the display name is trimmed the same way.
    JobNameResult jobNames = extractJobNames(job, null, datahubConf);
    jobInfo.setName(jobNames.displayName);
    jobInfo.setFlowUrn(dataFlowUrn);
    jobInfo.setType(DataJobInfo.Type.create(dataFlowUrn.getOrchestratorEntity()));
    jobInfo.setCustomProperties(jobTypeProperties(job));
    String description = getDescription(job);
    if (description != null) {
      jobInfo.setDescription(description);
    }
    // No created time: a JobEvent is sent whenever the job definition is (re)declared, so its
    // eventTime is not when the job was created, and patching it would move that time forward on
    // every event.
    datahubJob.setJobInfo(jobInfo);
    datahubJob.setJobUrn(new DataJobUrn(dataFlowUrn, jobNames.urnName));

    processJobInputs(datahubJob, event.getInputs(), job, event.getEventTime(), datahubConf);
    processJobOutputs(datahubJob, event.getOutputs(), job, event.getEventTime(), datahubConf);

    return datahubJob;
  }

  /**
   * Converts an OpenLineage {@code DatasetEvent} — dataset metadata with neither a run nor a job —
   * into dataset aspects. This is how the spec describes a table that nobody just wrote: a catalog
   * crawler, or dbt emitting model metadata.
   */
  public static List<MetadataChangeProposal> convertDatasetEventToMcps(
      OpenLineage.DatasetEvent event, DatahubOpenlineageConfig datahubConf) throws IOException {
    if (event.getDataset() == null) {
      throw new IllegalArgumentException("OpenLineage DatasetEvent carries no dataset");
    }
    OpenLineage.StaticDataset dataset = event.getDataset();
    Optional<DatasetUrn> datasetUrn = convertOpenlineageDatasetToDatasetUrn(dataset, datahubConf);
    if (!datasetUrn.isPresent()) {
      throw new IllegalArgumentException(
          "Unable to derive a dataset URN from namespace '"
              + dataset.getNamespace()
              + "' and name '"
              + dataset.getName()
              + "'");
    }

    DatahubDataset.DatahubDatasetBuilder builder = DatahubDataset.builder();
    builder.urn(datasetUrn.get());
    // Not gated on materializeDataset, unlike the run and job paths. That flag decides whether a
    // dataset is created as a side effect of lineage; a DatasetEvent's facets are its whole
    // payload, so gating them would accept the event and store nothing. The dataset key and status
    // writes stay gated in DatahubJob.datasetOnlyMcps.
    builder.schemaMetadata(getSchemaMetadata(dataset, datahubConf));
    builder.tags(getDatasetTags(dataset));
    builder.ownership(getDatasetOwnership(dataset));
    builder.properties(getDatasetProperties(dataset));
    builder.documentation(getDatasetDocumentation(dataset, event.getEventTime()));
    DatasetProfile profile = getDatasetProfile(dataset, event.getEventTime());
    if (profile != null) {
      builder.profile(profile);
    }
    Operation operation = getOperation(dataset, event.getEventTime());
    if (operation != null) {
      builder.operation(operation);
    }

    return DatahubJob.datasetOnlyMcps(builder.build(), datahubConf);
  }

  public static SchemaMetadata getSchemaMetadata(
      OpenLineage.Dataset dataset, DatahubOpenlineageConfig mappingConfig) {
    return convertOpenlineageDatasetToDatasetUrn(dataset, mappingConfig)
        .map(datasetUrn -> getSchemaMetadata(dataset, datasetUrn))
        .orElse(null);
  }

  /**
   * Builds the schemaMetadata aspect for a dataset already resolved to {@code datasetUrn}. The
   * platform is taken from that URN rather than re-derived from the raw namespace, which would skip
   * symlink resolution and report e.g. hdfs for a dataset whose URN is a Hive table.
   */
  public static SchemaMetadata getSchemaMetadata(
      OpenLineage.Dataset dataset, DatasetUrn datasetUrn) {
    SchemaFieldArray schemaFieldArray = new SchemaFieldArray();
    List<String> simplePaths = new ArrayList<>();
    // Per OpenLineage spec (https://openlineage.io/spec/facets/1-2-0/SchemaDatasetFacet.json),
    // "fields" is NOT a required property - it can be omitted entirely.
    // Producers like Trino may send SchemaDatasetFacet without fields.
    // We handle this gracefully to avoid NPE.
    if ((dataset.getFacets() == null)
        || (dataset.getFacets().getSchema() == null)
        || (dataset.getFacets().getSchema().getFields() == null)) {
      log.warn(
          "SchemaDatasetFacet has null or missing fields for dataset '{}' - skipping schema metadata extraction",
          dataset.getName());
      return null;
    }
    dataset
        .getFacets()
        .getSchema()
        .getFields()
        .forEach(
            field ->
                addSchemaFieldRecursively(
                    field, V2_SCHEMA_ROOT, "", schemaFieldArray, simplePaths));
    // Keep v2 fieldPaths only when the schema needs them (array/union present); otherwise downgrade
    // to simple dotted paths so flat and struct-only schemas stay v1, matching DataHub's
    // convention.
    if (!schemaRequiresV2(schemaFieldArray)) {
      for (int i = 0; i < schemaFieldArray.size(); i++) {
        schemaFieldArray.get(i).setFieldPath(simplePaths.get(i));
      }
    }
    SchemaMetadata schemaMetadata = new SchemaMetadata();
    schemaMetadata.setPlatformSchema(new SchemaMetadata.PlatformSchema());
    schemaMetadata.setSchemaName("");
    schemaMetadata.setVersion(1L);
    schemaMetadata.setHash("");

    MySqlDDL ddl = new MySqlDDL();
    ddl.setTableSchema(OpenLineageClientUtils.toJson(dataset.getFacets().getSchema().getFields()));
    SchemaMetadata.PlatformSchema platformSchema = new SchemaMetadata.PlatformSchema();
    platformSchema.setMySqlDDL(ddl);
    schemaMetadata.setPlatformSchema(platformSchema);
    schemaMetadata.setPlatform(datasetUrn.getPlatformEntity());

    schemaMetadata.setFields(schemaFieldArray);
    return schemaMetadata;
  }
}
