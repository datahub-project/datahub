package com.linkedin.metadata.authorization;

import static com.linkedin.metadata.authorization.Disjunctive.DENY_ACCESS;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.Constants;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;

/** This policies config file defines the base set of privileges that DataHub supports. */
public class PoliciesConfig {

  public static final String PLATFORM_POLICY_TYPE = "PLATFORM";
  public static final String METADATA_POLICY_TYPE = "METADATA";
  public static final String ACTIVE_POLICY_STATE = "ACTIVE";
  public static final String INACTIVE_POLICY_STATE = "INACTIVE";

  // Platform Privileges //

  public static final Privilege MANAGE_POLICIES_PRIVILEGE =
      Privilege.of(
          "MANAGE_POLICIES",
          "Manage Policies",
          "Create and remove access control policies. Be careful - Actors with this privilege are effectively super users.");

  public static final Privilege MANAGE_INGESTION_PRIVILEGE =
      Privilege.of(
          "MANAGE_INGESTION",
          "Manage Metadata Ingestion",
          "Create, remove, and update Metadata Ingestion sources.");

  static final Privilege MANAGE_SECRETS_PRIVILEGE =
      Privilege.of(
          "MANAGE_SECRETS", "Manage Secrets", "Create & remove Secrets stored inside DataHub.");

  public static final Privilege MANAGE_USERS_AND_GROUPS_PRIVILEGE =
      Privilege.of(
          "MANAGE_USERS_AND_GROUPS",
          "Manage Users & Groups",
          "Create, remove, and update users and groups on DataHub.");

  static final Privilege CREATE_USERS_AND_GROUPS_PRIVILEGE =
      Privilege.of(
          "CREATE_USERS_AND_GROUPS",
          "Create Users & Groups",
          "Create users and groups on DataHub.");

  static final Privilege UPDATE_USERS_AND_GROUPS_PRIVILEGE =
      Privilege.of(
          "UPDATE_USERS_AND_GROUPS",
          "Update Users & Groups",
          "Update users and groups on DataHub.");

  static final Privilege CREATE_USERS_PRIVILEGE =
      Privilege.of("CREATE_USERS", "Create Users", "Create users on DataHub.");

  static final Privilege UPDATE_USERS_PRIVILEGE =
      Privilege.of("UPDATE_USERS", "Update Users", "Update users on DataHub.");

  static final Privilege CREATE_GROUPS_PRIVILEGE =
      Privilege.of("CREATE_GROUPS", "Create Groups", "Create groups on DataHub.");

  static final Privilege UPDATE_GROUPS_PRIVILEGE =
      Privilege.of("UPDATE_GROUPS", "Update Groups", "Update groups on DataHub.");

  private static final Privilege VIEW_ANALYTICS_PRIVILEGE =
      Privilege.of("VIEW_ANALYTICS", "View Analytics", "View the DataHub analytics dashboard.");

  public static final Privilege GET_ANALYTICS_PRIVILEGE =
      Privilege.of(
          "GET_ANALYTICS_PRIVILEGE",
          "Analytics API access",
          "API read access to raw analytics data.");

  public static final Privilege GENERATE_PERSONAL_ACCESS_TOKENS_PRIVILEGE =
      Privilege.of(
          "GENERATE_PERSONAL_ACCESS_TOKENS",
          "Generate Personal Access Tokens",
          "Generate personal access tokens for use with DataHub APIs.");

  public static final Privilege MANAGE_ACCESS_TOKENS =
      Privilege.of(
          "MANAGE_ACCESS_TOKENS",
          "Manage All Access Tokens",
          "Create, list and revoke access tokens on behalf of users in DataHub. Be careful - Actors with this "
              + "privilege are effectively super users that can impersonate other users.");

  public static final Privilege MANAGE_DOMAINS_PRIVILEGE =
      Privilege.of("MANAGE_DOMAINS", "Manage Domains", "Create and remove Asset Domains.");

  public static final Privilege MANAGE_ALL_DATA_PRODUCTS_PRIVILEGE =
      Privilege.of(
          "MANAGE_ALL_DATA_PRODUCTS",
          "Manage All Data Products",
          "Create, edit, and remove Data Products in any Domain.");

  public static final Privilege MANAGE_GLOBAL_ANNOUNCEMENTS_PRIVILEGE =
      Privilege.of(
          "MANAGE_GLOBAL_ANNOUNCEMENTS",
          "Manage Home Page Posts",
          "Create and delete home page posts");

  public static final Privilege VIEW_TESTS_PRIVILEGE =
      Privilege.of("VIEW_TESTS", "View Tests", "View Asset Tests.");

  public static final Privilege MANAGE_TESTS_PRIVILEGE =
      Privilege.of("MANAGE_TESTS", "Manage Tests", "Create and remove Asset Tests.");

  public static final Privilege MANAGE_GLOSSARIES_PRIVILEGE =
      Privilege.of(
          "MANAGE_GLOSSARIES", "Manage Glossaries", "Create, edit, and remove Glossary Entities");

  public static final Privilege MANAGE_USER_CREDENTIALS_PRIVILEGE =
      Privilege.of(
          "MANAGE_USER_CREDENTIALS",
          "Manage User Credentials",
          "Manage credentials for native DataHub users, including inviting new users and resetting passwords");

  public static final Privilege MANAGE_TAGS_PRIVILEGE =
      Privilege.of("MANAGE_TAGS", "Manage Tags", "Create and remove Tags.");

  public static final Privilege VIEW_MANAGE_TAGS_PRIVILEGE =
      Privilege.of("VIEW_MANAGE_TAGS", "View Manage Tags", "View the 'Manage Tags' page.");

  public static final Privilege CREATE_TAGS_PRIVILEGE =
      Privilege.of("CREATE_TAGS", "Create Tags", "Create new Tags.");

  public static final Privilege CREATE_DOMAINS_PRIVILEGE =
      Privilege.of("CREATE_DOMAINS", "Create Domains", "Create new Domains.");

  public static final Privilege CREATE_LOGICAL_MODELS_PRIVILEGE =
      Privilege.of("CREATE_LOGICAL_MODELS", "Create Logical Models", "Create new Logical Models.");

  public static final Privilege CREATE_GLOBAL_ANNOUNCEMENTS_PRIVILEGE =
      Privilege.of(
          "CREATE_GLOBAL_ANNOUNCEMENTS",
          "Create Global Announcements",
          "Create new Global Announcements.");

  public static final Privilege MANAGE_GLOBAL_VIEWS =
      Privilege.of(
          "MANAGE_GLOBAL_VIEWS",
          "Manage Public Views",
          "Create, update, and delete any Public (shared) Views.");

  public static final Privilege MANAGE_GLOBAL_SEARCH_TEMPLATES =
      Privilege.of(
          "MANAGE_GLOBAL_SEARCH_TEMPLATES",
          "Manage Global Search Templates",
          "Create, update, and delete any global (shared) search template, and make a personal search"
              + " template you own global.");

  public static final Privilege MANAGE_GLOBAL_OWNERSHIP_TYPES =
      Privilege.of(
          "MANAGE_GLOBAL_OWNERSHIP_TYPES",
          "Manage Ownership Types",
          "Create, update and delete Ownership Types.");

  public static final Privilege MANAGE_GLOBAL_SETTINGS =
      Privilege.of(
          "MANAGE_GLOBAL_SETTINGS",
          "Manage Platform Settings",
          "View and change platform-level settings, like integrations & notifications.");

  public static final Privilege MANAGE_SERVICE_ACCOUNTS_PRIVILEGE =
      Privilege.of(
          "MANAGE_SERVICE_ACCOUNTS",
          "Manage Service Accounts",
          "Create, update, and delete service accounts for programmatic API access.");

  public static final Privilege CREATE_BUSINESS_ATTRIBUTE_PRIVILEGE =
      Privilege.of(
          "CREATE_BUSINESS_ATTRIBUTE",
          "Create Business Attribute",
          "Create new Business Attribute.");

  public static final Privilege MANAGE_BUSINESS_ATTRIBUTE_PRIVILEGE =
      Privilege.of(
          "MANAGE_BUSINESS_ATTRIBUTE",
          "Manage Business Attribute",
          "Create, update, delete Business Attribute");

  public static final Privilege MANAGE_CONNECTIONS_PRIVILEGE =
      Privilege.of(
          "MANAGE_CONNECTIONS",
          "Manage Connections",
          "Manage connections to external DataHub platforms.");

  private static final Privilege MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE =
      Privilege.of(
          "MANAGE_STRUCTURED_PROPERTIES",
          "Manage Structured Properties",
          "Manage structured properties in your instance.");

  public static final Privilege MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE =
      Privilege.of(
          "MANAGE_CUSTOM_FABRIC_TYPES",
          "Manage Environments",
          "Create, edit, deprecate and delete custom environments.");

  public static final Privilege MANAGE_DOCUMENTS_PRIVILEGE =
      Privilege.of("MANAGE_DOCUMENTS", "Manage Documents", "Manage documents in DataHub");

  public static final Privilege VIEW_STRUCTURED_PROPERTIES_PAGE_PRIVILEGE =
      Privilege.of(
          "VIEW_STRUCTURED_PROPERTIES_PAGE",
          "View Structured Properties",
          "View structured properties in your instance.");

  public static final Privilege MANAGE_DOCUMENTATION_FORMS_PRIVILEGE =
      Privilege.of(
          "MANAGE_DOCUMENTATION_FORMS",
          "Manage Documentation Forms",
          "Manage forms assigned to assets to assist in documentation efforts.");

  public static final Privilege MANAGE_FEATURES_PRIVILEGE =
      Privilege.of(
          "MANAGE_FEATURES", "Manage Features", "Umbrella privilege to manage all features.");

  public static final Privilege MANAGE_SYSTEM_OPERATIONS_PRIVILEGE =
      Privilege.of(
          "MANAGE_SYSTEM_OPERATIONS",
          "Manage System Operations",
          "Allow access to all system operations/management APIs and controls.");

  public static final Privilege VIEW_SYSTEM_STATUS_PRIVILEGE =
      Privilege.of(
          "VIEW_SYSTEM_STATUS",
          "View System Status",
          "View non-sensitive system status such as consumer lag, messaging transport, and registered consumers. Does not include system information, full system configuration, raw index access, or operational controls.");

  public static final Privilege GET_PLATFORM_EVENTS_PRIVILEGE =
      Privilege.of(
          "GET_PLATFORM_EVENTS",
          "Get Platform Events",
          "The ability to use the Events API to read Platform Events - Entity Change Events and Notification Request Events.");

  public static final Privilege GET_METADATA_CHANGE_LOG_EVENTS =
      Privilege.of(
          "GET_METADATA_CHANGE_LOG_EVENTS",
          "Get Metadata Change Log Events",
          "The ability to use the Events API to read Metadata Change Log, or all low-level Metadata Change Events.");

  public static final Privilege MANAGE_HOME_PAGE_TEMPLATES_PRIVILEGE =
      Privilege.of(
          "MANAGE_HOME_PAGE_TEMPLATES",
          "Manage Home Page Templates",
          "Privilege allowing users to manage the default home page template and the global modules in it.");

  public static final Privilege GET_TOPIC_EVENTS_PRIVILEGE =
      Privilege.of(
          "GET_TOPIC_EVENTS",
          "Get Topic Events",
          "The ability to use the Events API to read events from custom Kafka topics.");

  /**
   * A distinct, platform-level privilege, not a resource-scoped one: it is not checked against any
   * particular query's subject datasets, so an actor who holds it can view every Query entity's SQL
   * text unconditionally, with no per-dataset restriction — see {@code
   * EntityAspectAuthorizationUtils#filterViewableQueryEntities}, which checks this privilege first
   * and short-circuits the ordinary {@code VIEW_ENTITY_QUERIES} subject-dataset logic entirely when
   * it is held. This is what makes it useful for the one case {@code VIEW_ENTITY_QUERIES} can never
   * cover on its own: a query with no recorded {@code querySubjects} has no dataset for a
   * resource-scoped policy to grant against and is otherwise fail-closed to every actor, including
   * root/admin — but the privilege is not limited to that case; holding it means seeing every
   * query, subjects or not. It is READ-only by construction and is never consulted by any
   * CREATE/EDIT/DELETE check, so granting it (e.g. to a read-only "Reader" role) cannot confer any
   * write capability — unlike {@code MANAGE_} privileges, which this deliberately is not one of.
   */
  public static final Privilege VIEW_ALL_QUERIES_PRIVILEGE =
      Privilege.of(
          "VIEW_ALL_QUERIES",
          "View All Queries",
          "The ability to view every Query's SQL text unconditionally, with no per-dataset "
              + "restriction — including queries with no recorded subject dataset (orphan "
              + "queries), which VIEW_ENTITY_QUERIES alone can never grant access to.");

  public static final List<Privilege> PLATFORM_PRIVILEGES =
      ImmutableList.of(
          MANAGE_POLICIES_PRIVILEGE,
          MANAGE_USERS_AND_GROUPS_PRIVILEGE,
          CREATE_USERS_AND_GROUPS_PRIVILEGE,
          UPDATE_USERS_AND_GROUPS_PRIVILEGE,
          CREATE_USERS_PRIVILEGE,
          UPDATE_USERS_PRIVILEGE,
          CREATE_GROUPS_PRIVILEGE,
          UPDATE_GROUPS_PRIVILEGE,
          VIEW_ANALYTICS_PRIVILEGE,
          GET_ANALYTICS_PRIVILEGE,
          MANAGE_DOMAINS_PRIVILEGE,
          MANAGE_ALL_DATA_PRODUCTS_PRIVILEGE,
          MANAGE_GLOBAL_ANNOUNCEMENTS_PRIVILEGE,
          MANAGE_INGESTION_PRIVILEGE,
          MANAGE_SECRETS_PRIVILEGE,
          GENERATE_PERSONAL_ACCESS_TOKENS_PRIVILEGE,
          MANAGE_ACCESS_TOKENS,
          MANAGE_SERVICE_ACCOUNTS_PRIVILEGE,
          VIEW_TESTS_PRIVILEGE,
          MANAGE_TESTS_PRIVILEGE,
          MANAGE_GLOSSARIES_PRIVILEGE,
          MANAGE_USER_CREDENTIALS_PRIVILEGE,
          MANAGE_TAGS_PRIVILEGE,
          VIEW_MANAGE_TAGS_PRIVILEGE,
          CREATE_TAGS_PRIVILEGE,
          CREATE_DOMAINS_PRIVILEGE,
          CREATE_LOGICAL_MODELS_PRIVILEGE,
          CREATE_GLOBAL_ANNOUNCEMENTS_PRIVILEGE,
          MANAGE_GLOBAL_VIEWS,
          MANAGE_GLOBAL_SEARCH_TEMPLATES,
          MANAGE_GLOBAL_OWNERSHIP_TYPES,
          MANAGE_GLOBAL_SETTINGS,
          CREATE_BUSINESS_ATTRIBUTE_PRIVILEGE,
          MANAGE_BUSINESS_ATTRIBUTE_PRIVILEGE,
          MANAGE_CONNECTIONS_PRIVILEGE,
          MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE,
          MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE,
          MANAGE_DOCUMENTS_PRIVILEGE,
          VIEW_STRUCTURED_PROPERTIES_PAGE_PRIVILEGE,
          MANAGE_DOCUMENTATION_FORMS_PRIVILEGE,
          MANAGE_FEATURES_PRIVILEGE,
          MANAGE_SYSTEM_OPERATIONS_PRIVILEGE,
          VIEW_SYSTEM_STATUS_PRIVILEGE,
          GET_PLATFORM_EVENTS_PRIVILEGE,
          GET_METADATA_CHANGE_LOG_EVENTS,
          MANAGE_HOME_PAGE_TEMPLATES_PRIVILEGE,
          GET_TOPIC_EVENTS_PRIVILEGE,
          VIEW_ALL_QUERIES_PRIVILEGE);

  // Resource Privileges //

  public static final Privilege VIEW_ENTITY_PAGE_PRIVILEGE =
      Privilege.of("VIEW_ENTITY_PAGE", "View Entity Page", "The ability to view the entity page.");

  static final Privilege EXISTS_ENTITY_PRIVILEGE =
      Privilege.of(
          "EXISTS_ENTITY", "Entity Exists", "The ability to determine whether the entity exists.");
  static final Privilege EXECUTE_ENTITY_PRIVILEGE =
      Privilege.of("EXECUTE_ENTITY", "Execute Entity", "The ability to execute an Entity.");

  static final Privilege CREATE_ENTITY_PRIVILEGE =
      Privilege.of(
          "CREATE_ENTITY", "Create Entity", "The ability to create an entity if it doesn't exist.");

  public static final Privilege EDIT_ENTITY_TAGS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_TAGS", "Edit Tags", "The ability to add and remove tags to an asset.");

  public static final Privilege EDIT_ENTITY_GLOSSARY_TERMS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_GLOSSARY_TERMS",
          "Edit Glossary Terms",
          "The ability to add and remove glossary terms to an asset.");

  public static final Privilege EDIT_ENTITY_OWNERS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_OWNERS",
          "Edit Owners",
          "The ability to add and remove owners of an entity.");

  public static final Privilege EDIT_ENTITY_DOCS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_DOCS",
          "Edit Description",
          "The ability to edit the description (documentation) of an entity.");

  public static final Privilege EDIT_ENTITY_DOC_LINKS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_DOC_LINKS",
          "Edit Links",
          "The ability to edit links associated with an entity.");

  public static final Privilege EDIT_ENTITY_STATUS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_STATUS",
          "Edit Status",
          "The ability to edit the status of an entity (soft deleted or not).");

  public static final Privilege EDIT_ENTITY_LIFECYCLE_STAGE_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_LIFECYCLE_STAGE",
          "Edit Lifecycle Stage",
          "The ability to edit the lifecycle stage of an entity.");

  public static final Privilege EDIT_ENTITY_DOMAINS_PRIVILEGE =
      Privilege.of(
          "EDIT_DOMAINS_PRIVILEGE", "Edit Domain", "The ability to edit the Domain of an entity.");

  // can you edit the application applied to an entity
  public static final Privilege EDIT_ENTITY_APPLICATIONS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_APPLICATIONS_PRIVILEGE",
          "Edit Entity Applications",
          "The ability to edit the Applications of an entity.");

  public static final Privilege EDIT_ENTITY_DATA_PRODUCTS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_DATA_PRODUCTS",
          "Edit Data Product",
          "The ability to edit the Data Product of an entity.");

  public static final Privilege EDIT_ENTITY_DEPRECATION_PRIVILEGE =
      Privilege.of(
          "EDIT_DEPRECATION_PRIVILEGE",
          "Edit Deprecation",
          "The ability to edit the Deprecation status of an entity.");

  public static final Privilege EDIT_ENTITY_ASSERTIONS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_ASSERTIONS",
          "Edit Assertions",
          "The ability to add and remove assertions from an entity.");

  public static final Privilege EDIT_ENTITY_OPERATIONS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_OPERATIONS",
          "Edit Operations",
          "The ability to report or edit operations information about an entity.");

  public static final Privilege EDIT_ENTITY_INCIDENTS_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_INCIDENTS",
          "Edit Incidents",
          "The ability to create and remove incidents for an entity.");

  public static final Privilege EDIT_ENTITY_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY",
          "Edit Entity",
          "The ability to edit any information about an entity. Super user privileges for the entity.");

  static final Privilege DELETE_ENTITY_PRIVILEGE =
      Privilege.of("DELETE_ENTITY", "Delete", "The ability to delete this entity.");

  static final Privilege EDIT_LINEAGE_PRIVILEGE =
      Privilege.of(
          "EDIT_LINEAGE",
          "Edit Lineage",
          "The ability to add and remove lineage edges for this entity.");

  public static final Privilege EDIT_ENTITY_EMBED_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_EMBED",
          "Edit Embedded Content",
          "The ability to edit the embedded content for an entity.");

  public static final Privilege EDIT_ENTITY_PROPERTIES_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_PROPERTIES",
          "Edit Properties",
          "The ability to edit the properties for an entity.");

  public static final Privilege CREATE_ER_MODEL_RELATIONSHIP_PRIVILEGE =
      Privilege.of(
          "CREATE_ENTITY_ER_MODEL_RELATIONSHIP",
          "Create erModelRelationship",
          "The ability to add erModelRelationship on a dataset.");

  public static final Privilege MANAGE_ASSET_SUMMARY_PRIVILEGE =
      Privilege.of(
          "MANAGE_ASSET_SUMMARY",
          "Manage Asset Summary",
          "The ability to manage the asset summary tab for an entity.");

  public static final List<Privilege> COMMON_ENTITY_PRIVILEGES =
      ImmutableList.of(
          VIEW_ENTITY_PAGE_PRIVILEGE,
          EDIT_ENTITY_TAGS_PRIVILEGE,
          EDIT_ENTITY_GLOSSARY_TERMS_PRIVILEGE,
          EDIT_ENTITY_OWNERS_PRIVILEGE,
          EDIT_ENTITY_DOCS_PRIVILEGE,
          EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
          EDIT_ENTITY_STATUS_PRIVILEGE,
          EDIT_ENTITY_LIFECYCLE_STAGE_PRIVILEGE,
          EDIT_ENTITY_DOMAINS_PRIVILEGE,
          EDIT_ENTITY_APPLICATIONS_PRIVILEGE,
          EDIT_ENTITY_DATA_PRODUCTS_PRIVILEGE,
          EDIT_ENTITY_DEPRECATION_PRIVILEGE,
          EDIT_ENTITY_PRIVILEGE,
          DELETE_ENTITY_PRIVILEGE,
          EDIT_ENTITY_PROPERTIES_PRIVILEGE,
          EDIT_ENTITY_INCIDENTS_PRIVILEGE,
          CREATE_ENTITY_PRIVILEGE,
          EXISTS_ENTITY_PRIVILEGE,
          MANAGE_ASSET_SUMMARY_PRIVILEGE);

  // Dataset Privileges
  public static final Privilege EDIT_DATASET_COL_TAGS_PRIVILEGE =
      Privilege.of(
          "EDIT_DATASET_COL_TAGS",
          "Edit Dataset Column Tags",
          "The ability to edit the column (field) tags associated with a dataset schema.");

  public static final Privilege EDIT_DATASET_COL_GLOSSARY_TERMS_PRIVILEGE =
      Privilege.of(
          "EDIT_DATASET_COL_GLOSSARY_TERMS",
          "Edit Dataset Column Glossary Terms",
          "The ability to edit the column (field) glossary terms associated with a dataset schema.");

  public static final Privilege EDIT_DATASET_COL_PROPERTIES_PRIVILEGE =
      Privilege.of(
          "EDIT_DATASET_COL_PROPERTIES",
          "Edit Dataset Column Properties",
          "The ability to edit the column (field) structured properties associated with a dataset schema.");

  public static final Privilege EDIT_DATASET_COL_DESCRIPTION_PRIVILEGE =
      Privilege.of(
          "EDIT_DATASET_COL_DESCRIPTION",
          "Edit Dataset Column Descriptions",
          "The ability to edit the column (field) descriptions associated with a dataset schema.");

  public static final Privilege VIEW_DATASET_USAGE_PRIVILEGE =
      Privilege.of(
          "VIEW_DATASET_USAGE",
          "View Dataset Usage",
          "The ability to access dataset usage information (numeric usage statistics only —"
              + " viewing the SQL text of the dataset's top queries additionally requires View"
              + " Entity Queries or View All Queries).");

  public static final Privilege VIEW_DATASET_PROFILE_PRIVILEGE =
      Privilege.of(
          "VIEW_DATASET_PROFILE",
          "View Dataset Profile",
          "The ability to access dataset profile (snapshot statistics)");

  public static final Privilege VIEW_DATASET_OPERATIONS_PRIVILEGE =
      Privilege.of(
          "VIEW_DATASET_OPERATIONS",
          "View Dataset Operations",
          "The ability to access dataset operations (changes to dataset)");

  public static final Privilege EDIT_QUERIES_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_QUERIES",
          "Edit Dataset Queries",
          "The ability to edit the Queries for a Dataset.");

  public static final Privilege VIEW_ENTITY_QUERIES_PRIVILEGE =
      Privilege.of(
          "VIEW_ENTITY_QUERIES",
          "View Entity Queries",
          "The ability to view Queries for a Dataset, Chart, or Data Job.");

  public static final Privilege EDIT_ENTITY_DATA_CONTRACT_PRIVILEGE =
      Privilege.of(
          "EDIT_ENTITY_DATA_CONTRACT",
          "Edit Data Contract",
          "The ability to edit the Data Contract for an entity.");

  public static final Privilege DATA_READ_ONLY_PRIVILEGE =
      Privilege.of(
          "DATA_READ_ONLY",
          "Iceberg Catalog Read only data-access",
          "The ability to read the data in a dataset.");

  public static final Privilege DATA_READ_WRITE_PRIVILEGE =
      Privilege.of(
          "DATA_READ_WRITE",
          "Iceberg Catalog Read-write data-access",
          "The ability to read & write the data in a dataset.");

  public static final Privilege DATA_MANAGE_TABLES_PRIVILEGE =
      Privilege.of(
          "DATA_MANAGE_TABLES",
          "Manage Iceberg Tables",
          "The ability to create and drop Iceberg tables registered in DataHub.");

  public static final Privilege DATA_MANAGE_VIEWS_PRIVILEGE =
      Privilege.of(
          "DATA_MANAGE_VIEWS",
          "Manage Iceberg Views",
          "The ability to create and drop views registered in DataHub.");

  public static final Privilege DATA_MANAGE_NAMESPACES_PRIVILEGE =
      Privilege.of(
          "DATA_MANAGE_NAMESPACES",
          "Manage Iceberg Namespaces",
          "The ability to create and drop Iceberg namespaces registered in DataHub.");

  public static final Privilege DATA_LIST_ENTITIES_PRIVILEGE =
      Privilege.of(
          "DATA_LIST_ENTITIES",
          "List Iceberg Tables, Views & Namespaces",
          "The ability to list Iceberg tables, views and namespaces registered in DataHub.");

  // Tag Privileges
  public static final Privilege EDIT_TAG_COLOR_PRIVILEGE =
      Privilege.of("EDIT_TAG_COLOR", "Edit Tag Color", "The ability to change the color of a Tag.");

  // Group Privileges
  public static final Privilege EDIT_GROUP_MEMBERS_PRIVILEGE =
      Privilege.of(
          "EDIT_GROUP_MEMBERS",
          "Edit Group Members",
          "The ability to add and remove members to a group.");

  // User Privileges
  public static final Privilege EDIT_USER_PROFILE_PRIVILEGE =
      Privilege.of(
          "EDIT_USER_PROFILE",
          "Edit User Profile",
          "The ability to change the user's profile including display name, bio, title, profile image, etc.");

  // User + Group Privileges
  public static final Privilege EDIT_CONTACT_INFO_PRIVILEGE =
      Privilege.of(
          "EDIT_CONTACT_INFO",
          "Edit Contact Information",
          "The ability to change the contact information such as email & chat handles.");

  // Glossary Node Privileges
  public static final Privilege MANAGE_GLOSSARY_CHILDREN_PRIVILEGE =
      Privilege.of(
          "MANAGE_GLOSSARY_CHILDREN",
          "Manage Direct Glossary Children",
          "The ability to create and delete the direct children of this entity.");

  // Glossary Node Privileges
  public static final Privilege MANAGE_ALL_GLOSSARY_CHILDREN_PRIVILEGE =
      Privilege.of(
          "MANAGE_ALL_GLOSSARY_CHILDREN",
          "Manage All Glossary Children",
          "The ability to create and delete everything underneath this entity.");

  // REST API Specific Privileges (not adding to lists of privileges above as those affect GraphQL
  // as well)
  public static final Privilege GET_TIMELINE_PRIVILEGE =
      Privilege.of(
          "GET_TIMELINE_PRIVILEGE", "Get Timeline API", "The ability to use the GET Timeline API.");

  static final Privilege GET_ENTITY_PRIVILEGE =
      Privilege.of(
          "GET_ENTITY_PRIVILEGE",
          "Get Entity + Relationships API",
          "The ability to use the GET Entity and Relationships API.");

  static final Privilege GET_TIMESERIES_ASPECT_PRIVILEGE =
      Privilege.of(
          "GET_TIMESERIES_ASPECT_PRIVILEGE",
          "Get Timeseries Aspect API",
          "The ability to use the GET Timeseries Aspect API.");

  static final Privilege GET_COUNTS_PRIVILEGE =
      Privilege.of(
          "GET_COUNTS_PRIVILEGE",
          "Get Aspect/Entity Count APIs",
          "The ability to use the GET Aspect/Entity Count APIs.");

  public static final Privilege RESTORE_INDICES_PRIVILEGE =
      Privilege.of(
          "RESTORE_INDICES_PRIVILEGE",
          "Restore Indices API",
          "The ability to use the Restore Indices API.");

  public static final Privilege GET_TIMESERIES_INDEX_SIZES_PRIVILEGE =
      Privilege.of(
          "GET_TIMESERIES_INDEX_SIZES_PRIVILEGE",
          "Get Timeseries index sizes API",
          "The ability to use the get Timeseries indices size API.");

  public static final Privilege TRUNCATE_TIMESERIES_INDEX_PRIVILEGE =
      Privilege.of(
          "TRUNCATE_TIMESERIES_INDEX_PRIVILEGE",
          "Truncate timeseries aspect index size API",
          "The ability to use the API to truncate a timeseries index.");

  public static final Privilege GET_ES_TASK_STATUS_PRIVILEGE =
      Privilege.of(
          "GET_ES_TASK_STATUS_PRIVILEGE",
          "Get ES task status API",
          "The ability to use the get task status API for an ElasticSearch task.");

  public static final Privilege ES_EXPLAIN_QUERY_PRIVILEGE =
      Privilege.of(
          "ES_EXPLAIN_QUERY_PRIVILEGE",
          "Explain ElasticSearch Query API",
          "The ability to use the Operations API explain endpoint.");

  /* Prefer per entity READ */
  @Deprecated
  static final Privilege SEARCH_PRIVILEGE =
      Privilege.of("SEARCH_PRIVILEGE", "Search API", "The ability to access search APIs.");

  public static final Privilege SET_WRITEABLE_PRIVILEGE =
      Privilege.of(
          "SET_WRITEABLE_PRIVILEGE",
          "Enable/Disable Writeability API",
          "The ability to enable or disable GMS writeability for data migrations.");

  public static final Privilege APPLY_RETENTION_PRIVILEGE =
      Privilege.of(
          "APPLY_RETENTION_PRIVILEGE",
          "Apply Retention API",
          "The ability to apply retention using the API.");

  public static final Privilege PRODUCE_PLATFORM_EVENT_PRIVILEGE =
      Privilege.of(
          "PRODUCE_PLATFORM_EVENT_PRIVILEGE",
          "Produce Platform Event API",
          "The ability to produce Platform Events using the API.");

  public static final Privilege EDIT_DATASET_COL_BUSINESS_ATTRIBUTE_PRIVILEGE =
      Privilege.of(
          "EDIT_DATASET_COL_BUSINESS_ATTRIBUTE_PRIVILEGE",
          "Edit Dataset Column Business Attribute",
          "The ability to edit the column (field) Business Attribute associated with a dataset schema.");

  public static final ResourcePrivileges DATASET_PRIVILEGES =
      ResourcePrivileges.of(
          "dataset",
          "Datasets",
          "Datasets indexed by DataHub",
          Stream.of(
                  COMMON_ENTITY_PRIVILEGES,
                  ImmutableList.of(
                      VIEW_DATASET_USAGE_PRIVILEGE,
                      VIEW_DATASET_PROFILE_PRIVILEGE,
                      VIEW_DATASET_OPERATIONS_PRIVILEGE,
                      EDIT_DATASET_COL_DESCRIPTION_PRIVILEGE,
                      EDIT_DATASET_COL_PROPERTIES_PRIVILEGE,
                      EDIT_DATASET_COL_TAGS_PRIVILEGE,
                      EDIT_DATASET_COL_GLOSSARY_TERMS_PRIVILEGE,
                      EDIT_ENTITY_ASSERTIONS_PRIVILEGE,
                      EDIT_ENTITY_DATA_CONTRACT_PRIVILEGE,
                      EDIT_LINEAGE_PRIVILEGE,
                      EDIT_ENTITY_EMBED_PRIVILEGE,
                      EDIT_QUERIES_PRIVILEGE,
                      VIEW_ENTITY_QUERIES_PRIVILEGE,
                      // CREATE_ER_MODEL_RELATIONSHIP_PRIVILEGE, TODO: Remove this once confirmed
                      // safe.
                      DATA_READ_ONLY_PRIVILEGE,
                      DATA_READ_WRITE_PRIVILEGE,
                      EDIT_DATASET_COL_BUSINESS_ATTRIBUTE_PRIVILEGE))
              .flatMap(Collection::stream)
              .collect(Collectors.toList()));

  // Charts Privileges
  public static final ResourcePrivileges CHART_PRIVILEGES =
      ResourcePrivileges.of(
          "chart",
          "Charts",
          "Charts indexed by DataHub",
          Stream.concat(
                  COMMON_ENTITY_PRIVILEGES.stream(),
                  ImmutableList.of(
                      EDIT_LINEAGE_PRIVILEGE,
                      EDIT_ENTITY_EMBED_PRIVILEGE,
                      VIEW_ENTITY_QUERIES_PRIVILEGE)
                      .stream())
              .collect(Collectors.toList()));

  // Dashboard Privileges
  public static final ResourcePrivileges DASHBOARD_PRIVILEGES =
      ResourcePrivileges.of(
          "dashboard",
          "Dashboards",
          "Dashboards indexed by DataHub",
          Stream.concat(
                  COMMON_ENTITY_PRIVILEGES.stream(),
                  ImmutableList.of(EDIT_LINEAGE_PRIVILEGE, EDIT_ENTITY_EMBED_PRIVILEGE).stream())
              .collect(Collectors.toList()));

  // Data Doc Privileges
  public static final ResourcePrivileges NOTEBOOK_PRIVILEGES =
      ResourcePrivileges.of(
          "notebook", "Notebook", "Notebook indexed by DataHub", COMMON_ENTITY_PRIVILEGES);

  // Data Flow Privileges
  public static final ResourcePrivileges DATA_FLOW_PRIVILEGES =
      ResourcePrivileges.of(
          "dataFlow",
          "Data Pipelines",
          "Data Pipelines indexed by DataHub",
          COMMON_ENTITY_PRIVILEGES);

  // Data Job Privileges
  public static final ResourcePrivileges DATA_JOB_PRIVILEGES =
      ResourcePrivileges.of(
          "dataJob",
          "Data Tasks",
          "Data Tasks indexed by DataHub",
          Stream.concat(
                  COMMON_ENTITY_PRIVILEGES.stream(),
                  ImmutableList.of(EDIT_LINEAGE_PRIVILEGE, VIEW_ENTITY_QUERIES_PRIVILEGE).stream())
              .collect(Collectors.toList()));

  // Data Process Instance Privileges
  public static final ResourcePrivileges DATA_PROCESS_INSTANCE_PRIVILEGES =
      ResourcePrivileges.of(
          "dataProcessInstance",
          "Data Task/Pipeline Runs",
          "Data Tasks/Pipeline Runs indexed by DataHub",
          Stream.concat(COMMON_ENTITY_PRIVILEGES.stream(), Stream.of(EDIT_LINEAGE_PRIVILEGE))
              .collect(Collectors.toList()));

  // Tag Privileges
  public static final ResourcePrivileges TAG_PRIVILEGES =
      ResourcePrivileges.of(
          "tag",
          "Tags",
          "Tags indexed by DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_TAG_COLOR_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Container Privileges
  public static final ResourcePrivileges CONTAINER_PRIVILEGES =
      ResourcePrivileges.of(
          "container",
          "Containers",
          "Containers indexed by DataHub",
          Stream.of(
                  COMMON_ENTITY_PRIVILEGES,
                  ImmutableList.of(
                      DATA_MANAGE_NAMESPACES_PRIVILEGE,
                      DATA_MANAGE_TABLES_PRIVILEGE,
                      DATA_MANAGE_VIEWS_PRIVILEGE,
                      DATA_LIST_ENTITIES_PRIVILEGE))
              .flatMap(Collection::stream)
              .collect(Collectors.toList()));

  // Domain Privileges
  public static final Privilege MANAGE_DATA_PRODUCTS_PRIVILEGE =
      Privilege.of(
          "MANAGE_DATA_PRODUCTS",
          "Manage Data Products",
          "The ability to create, edit, and delete Data Products within a Domain");

  // Domain Privileges
  public static final ResourcePrivileges DOMAIN_PRIVILEGES =
      ResourcePrivileges.of(
          "domain",
          "Domains",
          "Domains created on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE,
              MANAGE_DATA_PRODUCTS_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Data Product Privileges
  public static final ResourcePrivileges DATA_PRODUCT_PRIVILEGES =
      ResourcePrivileges.of(
          "dataProduct",
          "Data Products",
          "Data Products created on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              EDIT_ENTITY_GLOSSARY_TERMS_PRIVILEGE,
              EDIT_ENTITY_DOMAINS_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Application Privileges
  public static final ResourcePrivileges APPLICATION_PRIVILEGES =
      ResourcePrivileges.of(
          "application",
          "Applications",
          "Applications created on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              EDIT_ENTITY_GLOSSARY_TERMS_PRIVILEGE,
              EDIT_ENTITY_DOMAINS_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Glossary Term Privileges
  public static final ResourcePrivileges GLOSSARY_TERM_PRIVILEGES =
      ResourcePrivileges.of(
          "glossaryTerm",
          "Glossary Terms",
          "Glossary Terms created on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
              EDIT_ENTITY_DEPRECATION_PRIVILEGE,
              EDIT_ENTITY_LIFECYCLE_STAGE_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Glossary Node Privileges
  public static final ResourcePrivileges GLOSSARY_NODE_PRIVILEGES =
      ResourcePrivileges.of(
          "glossaryNode",
          "Glossary Term Groups",
          "Glossary Term Groups created on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
              EDIT_ENTITY_DEPRECATION_PRIVILEGE,
              EDIT_ENTITY_LIFECYCLE_STAGE_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              MANAGE_GLOSSARY_CHILDREN_PRIVILEGE,
              MANAGE_ALL_GLOSSARY_CHILDREN_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Knowledge Article Privileges
  public static final ResourcePrivileges DOCUMENT_PRIVILEGES =
      ResourcePrivileges.of(
          "document",
          "Documents",
          "Documents created on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_DOC_LINKS_PRIVILEGE,
              EDIT_ENTITY_LIFECYCLE_STAGE_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE,
              EDIT_ENTITY_DOMAINS_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              EDIT_ENTITY_GLOSSARY_TERMS_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE,
              MANAGE_DOCUMENTS_PRIVILEGE));

  // Group Privileges
  public static final ResourcePrivileges CORP_GROUP_PRIVILEGES =
      ResourcePrivileges.of(
          "corpGroup",
          "Groups",
          "Groups on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_GROUP_MEMBERS_PRIVILEGE,
              EDIT_CONTACT_INFO_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // User Privileges
  public static final ResourcePrivileges CORP_USER_PRIVILEGES =
      ResourcePrivileges.of(
          "corpuser",
          "Users",
          "Users on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_CONTACT_INFO_PRIVILEGE,
              EDIT_USER_PROFILE_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE));

  // Properties Privileges
  public static final ResourcePrivileges STRUCTURED_PROPERTIES_PRIVILEGES =
      ResourcePrivileges.of(
          "structuredProperty",
          "Structured Properties",
          "Structured Properties",
          ImmutableList.of(
              CREATE_ENTITY_PRIVILEGE,
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE));

  public static final ResourcePrivileges CUSTOM_FABRIC_TYPE_PRIVILEGES =
      ResourcePrivileges.of(
          "customFabricType",
          "Environments",
          "Custom environments, beyond the built-in ones",
          ImmutableList.of(
              CREATE_ENTITY_PRIVILEGE,
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DEPRECATION_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE));

  // ERModelRelationship Privileges
  public static final ResourcePrivileges ER_MODEL_RELATIONSHIP_PRIVILEGES =
      ResourcePrivileges.of(
          "erModelRelationship",
          "ER Model Relationships",
          "Privileges for ER Model Relationships",
          COMMON_ENTITY_PRIVILEGES);
  public static final ResourcePrivileges BUSINESS_ATTRIBUTE_PRIVILEGES =
      ResourcePrivileges.of(
          "businessAttribute",
          "Business Attribute",
          "Business Attribute created on Datahub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_DOCS_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              EDIT_ENTITY_GLOSSARY_TERMS_PRIVILEGE));

  public static final ResourcePrivileges INGESTION_SOURCE_PRIVILEGES =
      ResourcePrivileges.of(
          Constants.INGESTION_SOURCE_ENTITY_NAME,
          "Ingestion Source",
          "Privileges for Ingestion sources",
          ImmutableList.of(
              DELETE_ENTITY_PRIVILEGE, EDIT_ENTITY_PRIVILEGE, EXECUTE_ENTITY_PRIVILEGE));

  // Version Set privileges
  public static final ResourcePrivileges VERSION_SET_PRIVILEGES =
      ResourcePrivileges.of(
          "versionSet",
          "Version Set",
          "A logical collection of versioned entities.",
          COMMON_ENTITY_PRIVILEGES);

  public static final ResourcePrivileges PLATFORM_INSTANCE_PRIVILEGES =
      ResourcePrivileges.of(
          "dataPlatformInstance",
          "Data Platform Instance",
          "Data Platform Instances on Datahub",
          ImmutableList.of(
              DATA_READ_ONLY_PRIVILEGE,
              DATA_READ_WRITE_PRIVILEGE,
              DATA_MANAGE_VIEWS_PRIVILEGE,
              DATA_MANAGE_TABLES_PRIVILEGE,
              DATA_MANAGE_NAMESPACES_PRIVILEGE,
              DATA_LIST_ENTITIES_PRIVILEGE));

  // DataHub View Privileges
  public static final ResourcePrivileges DATAHUB_VIEW_PRIVILEGES =
      ResourcePrivileges.of(
          Constants.DATAHUB_VIEW_ENTITY_NAME,
          "Views",
          "DataHub Views",
          ImmutableList.of(VIEW_ENTITY_PAGE_PRIVILEGE, EXISTS_ENTITY_PRIVILEGE));

  // ML Model Privileges
  public static final ResourcePrivileges ML_MODEL_PRIVILEGES =
      ResourcePrivileges.of(
          "mlModel",
          "ML Models",
          "ML Models indexed by DataHub",
          Stream.concat(COMMON_ENTITY_PRIVILEGES.stream(), Stream.of(EDIT_LINEAGE_PRIVILEGE))
              .collect(Collectors.toList()));

  // ML Model Group Privileges
  public static final ResourcePrivileges ML_MODEL_GROUP_PRIVILEGES =
      ResourcePrivileges.of(
          "mlModelGroup",
          "ML Model Groups",
          "ML Model Groups indexed by DataHub",
          Stream.concat(COMMON_ENTITY_PRIVILEGES.stream(), Stream.of(EDIT_LINEAGE_PRIVILEGE))
              .collect(Collectors.toList()));

  // ML Feature Privileges
  public static final ResourcePrivileges ML_FEATURE_PRIVILEGES =
      ResourcePrivileges.of(
          "mlFeature", "ML Features", "ML Features indexed by DataHub", COMMON_ENTITY_PRIVILEGES);

  // ML Feature Table Privileges
  public static final ResourcePrivileges ML_FEATURE_TABLE_PRIVILEGES =
      ResourcePrivileges.of(
          "mlFeatureTable",
          "ML Feature Tables",
          "ML Feature Tables indexed by DataHub",
          COMMON_ENTITY_PRIVILEGES);

  // Assertion Privileges. Assertions are usually managed through EDIT_ENTITY_ASSERTIONS on the
  // asserted entity (e.g. the dataset); these entries cover policies scoped to the assertion
  // itself.
  public static final ResourcePrivileges ASSERTION_PRIVILEGES =
      ResourcePrivileges.of(
          Constants.ASSERTION_ENTITY_NAME,
          "Assertions",
          "Data quality assertions on DataHub",
          ImmutableList.of(
              VIEW_ENTITY_PAGE_PRIVILEGE,
              EXISTS_ENTITY_PRIVILEGE,
              EDIT_ENTITY_TAGS_PRIVILEGE,
              EDIT_ENTITY_OWNERS_PRIVILEGE,
              EDIT_ENTITY_PROPERTIES_PRIVILEGE,
              EDIT_ENTITY_PRIVILEGE,
              CREATE_ENTITY_PRIVILEGE,
              DELETE_ENTITY_PRIVILEGE));

  public static final List<ResourcePrivileges> ENTITY_RESOURCE_PRIVILEGES =
      ImmutableList.of(
          DATASET_PRIVILEGES,
          DASHBOARD_PRIVILEGES,
          CHART_PRIVILEGES,
          DATA_FLOW_PRIVILEGES,
          DATA_JOB_PRIVILEGES,
          DATA_PROCESS_INSTANCE_PRIVILEGES,
          TAG_PRIVILEGES,
          CONTAINER_PRIVILEGES,
          DOMAIN_PRIVILEGES,
          GLOSSARY_TERM_PRIVILEGES,
          GLOSSARY_NODE_PRIVILEGES,
          DOCUMENT_PRIVILEGES,
          CORP_GROUP_PRIVILEGES,
          CORP_USER_PRIVILEGES,
          NOTEBOOK_PRIVILEGES,
          DATA_PRODUCT_PRIVILEGES,
          ER_MODEL_RELATIONSHIP_PRIVILEGES,
          BUSINESS_ATTRIBUTE_PRIVILEGES,
          STRUCTURED_PROPERTIES_PRIVILEGES,
          CUSTOM_FABRIC_TYPE_PRIVILEGES,
          INGESTION_SOURCE_PRIVILEGES,
          VERSION_SET_PRIVILEGES,
          PLATFORM_INSTANCE_PRIVILEGES,
          APPLICATION_PRIVILEGES,
          DATAHUB_VIEW_PRIVILEGES,
          ML_MODEL_PRIVILEGES,
          ML_MODEL_GROUP_PRIVILEGES,
          ML_FEATURE_PRIVILEGES,
          ML_FEATURE_TABLE_PRIVILEGES,
          ASSERTION_PRIVILEGES);

  // Merge all entity specific resource privileges to create a superset of all resource privileges
  public static final ResourcePrivileges ALL_RESOURCE_PRIVILEGES =
      ResourcePrivileges.of(
          "all",
          "All Types",
          "All Types",
          ENTITY_RESOURCE_PRIVILEGES.stream()
              .flatMap(resourcePrivileges -> resourcePrivileges.getPrivileges().stream())
              .distinct()
              .collect(Collectors.toList()));

  public static final List<ResourcePrivileges> RESOURCE_PRIVILEGES =
      ImmutableList.<ResourcePrivileges>builder()
          .addAll(ENTITY_RESOURCE_PRIVILEGES)
          .add(ALL_RESOURCE_PRIVILEGES)
          .build();

  /*
   * This is an attempt to piece together and organize CRUD-like semantics from the various existing
   * privileges. These are intended to govern lower level APIs to which CRUD semantics apply.
   *
   * These are collections of disjoint privileges, meaning a single privilege will grant access to
   * the operation.
   */
  public static Map<ApiGroup, Map<ApiOperation, Disjunctive<Conjunctive<Privilege>>>>
      API_PRIVILEGE_MAP =
          ImmutableMap.<ApiGroup, Map<ApiOperation, Disjunctive<Conjunctive<Privilege>>>>builder()
              .put(
                  ApiGroup.ENTITY,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(CREATE_ENTITY_PRIVILEGE, EDIT_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(DELETE_ENTITY_PRIVILEGE))
                      .put(ApiOperation.EXECUTE, Disjunctive.disjoint(EXECUTE_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              EXISTS_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              SEARCH_PRIVILEGE))
                      .build())
              .put(
                  ApiGroup.LINEAGE,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE, EDIT_LINEAGE_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              EDIT_LINEAGE_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE, EDIT_LINEAGE_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              EDIT_LINEAGE_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              EXISTS_ENTITY_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              SEARCH_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              EDIT_LINEAGE_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE))
                      .build())
              .put(
                  ApiGroup.RELATIONSHIP,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE, DELETE_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              EXISTS_ENTITY_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              SEARCH_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE))
                      .build())
              .put(
                  ApiGroup.ANALYTICS,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, DENY_ACCESS)
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              VIEW_ANALYTICS_PRIVILEGE,
                              GET_ANALYTICS_PRIVILEGE,
                              MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(ApiOperation.UPDATE, DENY_ACCESS)
                      .put(ApiOperation.DELETE, DENY_ACCESS)
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              VIEW_ANALYTICS_PRIVILEGE,
                              GET_ANALYTICS_PRIVILEGE,
                              SEARCH_PRIVILEGE,
                              MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .build())
              .put(
                  ApiGroup.TIMESERIES,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              GET_TIMESERIES_ASPECT_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(DELETE_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              EXISTS_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              SEARCH_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              GET_TIMESERIES_ASPECT_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE))
                      .build())
              .put(
                  ApiGroup.COUNTS,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, DENY_ACCESS)
                      .put(ApiOperation.READ, Disjunctive.disjoint(GET_COUNTS_PRIVILEGE))
                      .put(ApiOperation.UPDATE, DENY_ACCESS)
                      .put(ApiOperation.DELETE, DENY_ACCESS)
                      .put(ApiOperation.EXISTS, DENY_ACCESS)
                      .build())
              .build();

  /** Contains entity specific privileges, default to map above for non-specific entities */
  public static final Map<String, Map<ApiOperation, Disjunctive<Conjunctive<Privilege>>>>
      API_ENTITY_PRIVILEGE_MAP =
          ImmutableMap.<String, Map<ApiOperation, Disjunctive<Conjunctive<Privilege>>>>builder()
              .put(
                  Constants.POLICY_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_POLICIES_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.READ))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(MANAGE_POLICIES_PRIVILEGE))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(MANAGE_POLICIES_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.CORP_USER_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(
                              CREATE_USERS_AND_GROUPS_PRIVILEGE,
                              MANAGE_USERS_AND_GROUPS_PRIVILEGE,
                              CREATE_USERS_PRIVILEGE,
                              UPDATE_USERS_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.READ))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(
                              UPDATE_USERS_AND_GROUPS_PRIVILEGE,
                              MANAGE_USERS_AND_GROUPS_PRIVILEGE,
                              UPDATE_USERS_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(
                              MANAGE_USERS_AND_GROUPS_PRIVILEGE, UPDATE_USERS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.CORP_GROUP_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(
                              CREATE_USERS_AND_GROUPS_PRIVILEGE,
                              MANAGE_USERS_AND_GROUPS_PRIVILEGE,
                              CREATE_GROUPS_PRIVILEGE,
                              UPDATE_GROUPS_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.READ))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(
                              UPDATE_USERS_AND_GROUPS_PRIVILEGE,
                              MANAGE_USERS_AND_GROUPS_PRIVILEGE,
                              UPDATE_GROUPS_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(
                              MANAGE_USERS_AND_GROUPS_PRIVILEGE, UPDATE_GROUPS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.INGESTION_SOURCE_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.READ))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE, MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(DELETE_ENTITY_PRIVILEGE, MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.EXECUTE,
                          Disjunctive.disjoint(
                              EXECUTE_ENTITY_PRIVILEGE, MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.DISCOVERED_DATA_SOURCE_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.READ))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE, MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(DELETE_ENTITY_PRIVILEGE, MANAGE_INGESTION_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.DOCUMENT_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      // Standard ENTITY create (CREATE_ENTITY | EDIT_ENTITY) plus MANAGE_DOCUMENTS.
                      .put(
                          ApiOperation.CREATE,
                          new Disjunctive<>(
                              Stream.concat(
                                      API_PRIVILEGE_MAP
                                          .get(ApiGroup.ENTITY)
                                          .get(ApiOperation.CREATE)
                                          .stream(),
                                      Stream.of(Conjunctive.of(MANAGE_DOCUMENTS_PRIVILEGE)))
                                  .collect(Collectors.toList())))
                      .put(
                          ApiOperation.READ,
                          new Disjunctive<>(
                              Stream.concat(
                                      API_PRIVILEGE_MAP
                                          .get(ApiGroup.ENTITY)
                                          .get(ApiOperation.READ)
                                          .stream(),
                                      Stream.of(Conjunctive.of(MANAGE_DOCUMENTS_PRIVILEGE)))
                                  .collect(Collectors.toList())))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(EDIT_ENTITY_PRIVILEGE, MANAGE_DOCUMENTS_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(DELETE_ENTITY_PRIVILEGE, MANAGE_DOCUMENTS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              // Standard ENTITY privileges, plus MANAGE_GLOBAL_SEARCH_TEMPLATES for writes so a
              // manager can write global templates through the entity API. Which templates a writer
              // may change is decided per template by SearchTemplateValidator.
              .put(
                  Constants.SEARCH_TEMPLATE_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(
                              CREATE_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              MANAGE_GLOBAL_SEARCH_TEMPLATES))
                      .put(
                          ApiOperation.READ,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.READ))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(
                              EDIT_ENTITY_PRIVILEGE, MANAGE_GLOBAL_SEARCH_TEMPLATES))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(
                              DELETE_ENTITY_PRIVILEGE, MANAGE_GLOBAL_SEARCH_TEMPLATES))
                      .put(
                          ApiOperation.EXECUTE,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXECUTE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.SECRETS_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_SECRETS_PRIVILEGE))
                      .put(ApiOperation.READ, Disjunctive.disjoint(MANAGE_SECRETS_PRIVILEGE))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(MANAGE_SECRETS_PRIVILEGE))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(MANAGE_SECRETS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  // Connection details hold an encrypted credentials blob. The GraphQL connection
                  // APIs already require MANAGE_CONNECTIONS; without this entry the generic entity
                  // APIs return the blob to any user with the default view privileges.
                  Constants.DATAHUB_CONNECTION_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_CONNECTIONS_PRIVILEGE))
                      .put(ApiOperation.READ, Disjunctive.disjoint(MANAGE_CONNECTIONS_PRIVILEGE))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(MANAGE_CONNECTIONS_PRIVILEGE))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(MANAGE_CONNECTIONS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  // Retention configuration is platform-wide and is managed by GMS with system
                  // authorization; only system operators may read or change it through the generic
                  // entity APIs.
                  Constants.DATAHUB_RETENTION_ENTITY,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  // Upgrade requests and results drive system-update and bootstrap steps (a result
                  // marks a step as done). They are written by system-update and GMS with system
                  // authorization; only system operators may read or change them through the
                  // generic
                  // entity APIs.
                  Constants.DATA_HUB_UPGRADE_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(MANAGE_SYSTEM_OPERATIONS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.INVITE_TOKEN_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(MANAGE_USER_CREDENTIALS_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(MANAGE_USER_CREDENTIALS_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(MANAGE_USER_CREDENTIALS_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(MANAGE_USER_CREDENTIALS_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          API_PRIVILEGE_MAP.get(ApiGroup.ENTITY).get(ApiOperation.EXISTS))
                      .build())
              .put(
                  Constants.GLOBAL_SETTINGS_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_GLOBAL_SETTINGS))
                      .put(
                          ApiOperation.READ,
                          new Disjunctive<>(
                              Stream.concat(
                                      API_PRIVILEGE_MAP
                                          .get(ApiGroup.ENTITY)
                                          .get(ApiOperation.READ)
                                          .stream(),
                                      Stream.of(Conjunctive.of(MANAGE_GLOBAL_SETTINGS)))
                                  .collect(Collectors.toList())))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(MANAGE_GLOBAL_SETTINGS))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(MANAGE_GLOBAL_SETTINGS))
                      .put(
                          ApiOperation.EXISTS,
                          new Disjunctive<>(
                              Stream.concat(
                                      API_PRIVILEGE_MAP
                                          .get(ApiGroup.ENTITY)
                                          .get(ApiOperation.EXISTS)
                                          .stream(),
                                      Stream.of(Conjunctive.of(MANAGE_GLOBAL_SETTINGS)))
                                  .collect(Collectors.toList())))
                      .build())
              .put(
                  // Every snapshot copies what the policy allows, so only admins change it.
                  Constants.VERSION_SNAPSHOT_POLICY_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(ApiOperation.CREATE, Disjunctive.disjoint(MANAGE_GLOBAL_SETTINGS))
                      .put(
                          ApiOperation.READ,
                          new Disjunctive<>(
                              Stream.concat(
                                      API_PRIVILEGE_MAP
                                          .get(ApiGroup.ENTITY)
                                          .get(ApiOperation.READ)
                                          .stream(),
                                      Stream.of(Conjunctive.of(MANAGE_GLOBAL_SETTINGS)))
                                  .collect(Collectors.toList())))
                      .put(ApiOperation.UPDATE, Disjunctive.disjoint(MANAGE_GLOBAL_SETTINGS))
                      .put(ApiOperation.DELETE, Disjunctive.disjoint(MANAGE_GLOBAL_SETTINGS))
                      .put(
                          ApiOperation.EXISTS,
                          new Disjunctive<>(
                              Stream.concat(
                                      API_PRIVILEGE_MAP
                                          .get(ApiGroup.ENTITY)
                                          .get(ApiOperation.EXISTS)
                                          .stream(),
                                      Stream.of(Conjunctive.of(MANAGE_GLOBAL_SETTINGS)))
                                  .collect(Collectors.toList())))
                      .build())
              .put(
                  // regular entity level permissions + MANAGE_ACCESS_TOKENS
                  Constants.ACCESS_TOKEN_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(
                              MANAGE_ACCESS_TOKENS, CREATE_ENTITY_PRIVILEGE, EDIT_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              MANAGE_ACCESS_TOKENS,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(MANAGE_ACCESS_TOKENS, EDIT_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(MANAGE_ACCESS_TOKENS, DELETE_ENTITY_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              MANAGE_ACCESS_TOKENS,
                              EXISTS_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              SEARCH_PRIVILEGE))
                      .build())
              .put(
                  Constants.STRUCTURED_PROPERTY_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              VIEW_ENTITY_PAGE_PRIVILEGE, MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(
                              EDIT_ENTITY_PRIVILEGE, MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(
                              DELETE_ENTITY_PRIVILEGE, MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE))
                      .put(
                          ApiOperation.EXECUTE,
                          Disjunctive.disjoint(
                              EXECUTE_ENTITY_PRIVILEGE, MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              MANAGE_STRUCTURED_PROPERTIES_PRIVILEGE,
                              EXISTS_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              SEARCH_PRIVILEGE))
                      .build())
              // Each operation is allowed by Manage Environments, or by the matching entity
              // privilege, which a policy can scope to individual environments.
              .put(
                  Constants.CUSTOM_FABRIC_TYPE_ENTITY_NAME,
                  ImmutableMap.<ApiOperation, Disjunctive<Conjunctive<Privilege>>>builder()
                      .put(
                          ApiOperation.CREATE,
                          Disjunctive.disjoint(
                              CREATE_ENTITY_PRIVILEGE, MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE))
                      .put(
                          ApiOperation.READ,
                          Disjunctive.disjoint(
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              GET_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE))
                      .put(
                          ApiOperation.UPDATE,
                          Disjunctive.disjoint(
                              EDIT_ENTITY_PRIVILEGE, MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE))
                      .put(
                          ApiOperation.DELETE,
                          Disjunctive.disjoint(
                              DELETE_ENTITY_PRIVILEGE, MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE))
                      .put(
                          ApiOperation.EXECUTE,
                          Disjunctive.disjoint(
                              EXECUTE_ENTITY_PRIVILEGE, MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE))
                      .put(
                          ApiOperation.EXISTS,
                          Disjunctive.disjoint(
                              MANAGE_CUSTOM_FABRIC_TYPES_PRIVILEGE,
                              EXISTS_ENTITY_PRIVILEGE,
                              EDIT_ENTITY_PRIVILEGE,
                              DELETE_ENTITY_PRIVILEGE,
                              VIEW_ENTITY_PAGE_PRIVILEGE,
                              SEARCH_PRIVILEGE))
                      .build())
              .build();

  /**
   * Define default policies for given actors. Typically used to define allow privileges on self in
   * a common way across APIs
   *
   * @param actorUrn
   * @return
   */
  public static List<DataHubPolicyInfo> getDefaultPolicies(Urn actorUrn) {
    return ImmutableList.<DataHubPolicyInfo>builder()
        .add(
            new DataHubPolicyInfo()
                .setDisplayName("View Self")
                .setDescription("View self entity page.")
                .setActors(new DataHubActorFilter().setUsers(new UrnArray(actorUrn)))
                .setPrivileges(
                    Stream.of(VIEW_ENTITY_PAGE_PRIVILEGE, GET_ENTITY_PRIVILEGE)
                        .map(PoliciesConfig.Privilege::getType)
                        .collect(Collectors.toCollection(StringArray::new)))
                .setType(PoliciesConfig.METADATA_POLICY_TYPE)
                .setState(PoliciesConfig.ACTIVE_POLICY_STATE)
                .setEditable(false)
                .setResources(
                    new DataHubResourceFilter()
                        .setFilter(
                            new PolicyMatchFilter()
                                .setCriteria(
                                    new PolicyMatchCriterionArray(
                                        List.of(
                                            new PolicyMatchCriterion()
                                                .setField("URN")
                                                .setCondition(PolicyMatchCondition.EQUALS)
                                                .setValues(
                                                    new StringArray(
                                                        List.of(actorUrn.toString())))))))))
        .build();
  }

  @Data
  @Getter
  @AllArgsConstructor
  public static class Privilege {
    @Nonnull private String type;
    private String displayName;
    private String description;

    static Privilege of(String type, String displayName, String description) {
      return new Privilege(type, displayName, description);
    }

    // Not using displayName or description in equality by design
    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (o == null || getClass() != o.getClass()) return false;

      Privilege privilege = (Privilege) o;

      return type.equals(privilege.type);
    }

    @Override
    public int hashCode() {
      return type.hashCode();
    }
  }

  @Data
  @Getter
  @AllArgsConstructor
  public static class ResourcePrivileges {
    private String resourceType;
    private String resourceTypeDisplayName;
    private String resourceTypeDescription;
    private List<Privilege> privileges;

    static ResourcePrivileges of(
        String resourceType,
        String resourceTypeDisplayName,
        String resourceTypeDescription,
        List<Privilege> privileges) {
      return new ResourcePrivileges(
          resourceType, resourceTypeDisplayName, resourceTypeDescription, privileges);
    }
  }

  private PoliciesConfig() {}
}
