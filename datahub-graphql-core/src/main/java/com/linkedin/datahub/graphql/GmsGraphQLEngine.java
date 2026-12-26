package com.linkedin.datahub.graphql;

import static com.linkedin.datahub.graphql.Constants.*;
import static com.linkedin.metadata.Constants.*;
import static graphql.scalars.ExtendedScalars.*;

import com.datahub.authentication.AccessTokenConfiguration;
import com.datahub.authentication.AuthenticationConfiguration;
import com.datahub.authentication.group.GroupService;
import com.datahub.authentication.invite.InviteTokenService;
import com.datahub.authentication.post.PostService;
import com.datahub.authentication.token.StatefulTokenService;
import com.datahub.authentication.user.NativeUserService;
import com.datahub.authorization.AuthorizationConfiguration;
import com.datahub.authorization.role.RoleService;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.VersionedUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.analytics.resolver.AnalyticsChartTypeResolver;
import com.linkedin.datahub.graphql.analytics.resolver.GetChartsResolver;
import com.linkedin.datahub.graphql.analytics.resolver.GetHighlightsResolver;
import com.linkedin.datahub.graphql.analytics.resolver.GetMetadataAnalyticsResolver;
import com.linkedin.datahub.graphql.analytics.resolver.IsAnalyticsEnabledResolver;
import com.linkedin.datahub.graphql.analytics.service.AnalyticsService;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.featureflags.FeatureFlags;
import com.linkedin.datahub.graphql.generated.*;
import com.linkedin.datahub.graphql.loaders.ContainerEntityCountsBatchLoader;
import com.linkedin.datahub.graphql.loaders.DomainEntityCountsBatchLoader;
import com.linkedin.datahub.graphql.loaders.EntityExistsBatchLoader;
import com.linkedin.datahub.graphql.loaders.ParentContainersBatchLoader;
import com.linkedin.datahub.graphql.loaders.ParentNodesBatchLoader;
import com.linkedin.datahub.graphql.loaders.SiblingsSearchBatchLoader;
import com.linkedin.datahub.graphql.loaders.VersionSetPropertiesBatchLoader;
import com.linkedin.datahub.graphql.plugins.SemanticSearchPlugin;
import com.linkedin.datahub.graphql.resolvers.MeResolver;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.datahub.graphql.resolvers.application.BatchSetApplicationResolver;
import com.linkedin.datahub.graphql.resolvers.application.BatchUnsetApplicationResolver;
import com.linkedin.datahub.graphql.resolvers.application.CreateApplicationResolver;
import com.linkedin.datahub.graphql.resolvers.application.DeleteApplicationResolver;
import com.linkedin.datahub.graphql.resolvers.application.ParentApplicationsResolver;
import com.linkedin.datahub.graphql.resolvers.assertion.AssertionRunEventResolver;
import com.linkedin.datahub.graphql.resolvers.assertion.DeleteAssertionResolver;
import com.linkedin.datahub.graphql.resolvers.assertion.EntityAssertionsResolver;
import com.linkedin.datahub.graphql.resolvers.assertion.ReportAssertionResultResolver;
import com.linkedin.datahub.graphql.resolvers.assertion.UpsertCustomAssertionResolver;
import com.linkedin.datahub.graphql.resolvers.auth.CreateAccessTokenResolver;
import com.linkedin.datahub.graphql.resolvers.auth.CreateServiceAccountResolver;
import com.linkedin.datahub.graphql.resolvers.auth.DebugAccessResolver;
import com.linkedin.datahub.graphql.resolvers.auth.DeleteServiceAccountResolver;
import com.linkedin.datahub.graphql.resolvers.auth.GetAccessTokenMetadataResolver;
import com.linkedin.datahub.graphql.resolvers.auth.GetAccessTokenResolver;
import com.linkedin.datahub.graphql.resolvers.auth.GetServiceAccountResolver;
import com.linkedin.datahub.graphql.resolvers.auth.ListAccessTokensResolver;
import com.linkedin.datahub.graphql.resolvers.auth.ListServiceAccountsResolver;
import com.linkedin.datahub.graphql.resolvers.auth.RevokeAccessTokenResolver;
import com.linkedin.datahub.graphql.resolvers.auth.UpdateServiceAccountDefaultViewResolver;
import com.linkedin.datahub.graphql.resolvers.browse.BrowsePathsResolver;
import com.linkedin.datahub.graphql.resolvers.browse.BrowseResolver;
import com.linkedin.datahub.graphql.resolvers.browse.EntityBrowsePathsResolver;
import com.linkedin.datahub.graphql.resolvers.businessattribute.AddBusinessAttributeResolver;
import com.linkedin.datahub.graphql.resolvers.businessattribute.CreateBusinessAttributeResolver;
import com.linkedin.datahub.graphql.resolvers.businessattribute.DeleteBusinessAttributeResolver;
import com.linkedin.datahub.graphql.resolvers.businessattribute.ListBusinessAttributesResolver;
import com.linkedin.datahub.graphql.resolvers.businessattribute.RemoveBusinessAttributeResolver;
import com.linkedin.datahub.graphql.resolvers.businessattribute.UpdateBusinessAttributeResolver;
import com.linkedin.datahub.graphql.resolvers.chart.BrowseV2Resolver;
import com.linkedin.datahub.graphql.resolvers.chart.ChartStatsSummaryResolver;
import com.linkedin.datahub.graphql.resolvers.config.AppConfigResolver;
import com.linkedin.datahub.graphql.resolvers.config.ProductUpdateResolver;
import com.linkedin.datahub.graphql.resolvers.connection.UpsertConnectionResolver;
import com.linkedin.datahub.graphql.resolvers.container.ContainerEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.container.ParentContainersResolver;
import com.linkedin.datahub.graphql.resolvers.customfabrictype.CreateCustomFabricTypeResolver;
import com.linkedin.datahub.graphql.resolvers.customfabrictype.DeleteCustomFabricTypeResolver;
import com.linkedin.datahub.graphql.resolvers.customfabrictype.ListCustomFabricTypesResolver;
import com.linkedin.datahub.graphql.resolvers.customfabrictype.UpdateCustomFabricTypeResolver;
import com.linkedin.datahub.graphql.resolvers.dashboard.DashboardStatsSummaryResolver;
import com.linkedin.datahub.graphql.resolvers.dashboard.DashboardUsageStatsResolver;
import com.linkedin.datahub.graphql.resolvers.datacontract.EntityDataContractResolver;
import com.linkedin.datahub.graphql.resolvers.datacontract.UpsertDataContractResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.BatchAddToDataProductsResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.BatchRemoveFromDataProductsResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.BatchSetDataProductResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.BulkEntityDataProductsResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.CreateDataProductResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.DeleteDataProductResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.ListDataProductAssetsResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.ParentDataProductsResolver;
import com.linkedin.datahub.graphql.resolvers.dataproduct.UpdateDataProductResolver;
import com.linkedin.datahub.graphql.resolvers.dataset.DatasetOperationsStatsResolver;
import com.linkedin.datahub.graphql.resolvers.dataset.DatasetStatsSummaryResolver;
import com.linkedin.datahub.graphql.resolvers.dataset.DatasetUsageStatsResolver;
import com.linkedin.datahub.graphql.resolvers.dataset.IsAssignedToMeResolver;
import com.linkedin.datahub.graphql.resolvers.deprecation.UpdateDeprecationResolver;
import com.linkedin.datahub.graphql.resolvers.domain.CreateDomainResolver;
import com.linkedin.datahub.graphql.resolvers.domain.DeleteDomainResolver;
import com.linkedin.datahub.graphql.resolvers.domain.DomainEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.domain.ListDomainsResolver;
import com.linkedin.datahub.graphql.resolvers.domain.ParentDomainsResolver;
import com.linkedin.datahub.graphql.resolvers.domain.SetDomainResolver;
import com.linkedin.datahub.graphql.resolvers.domain.UnsetDomainResolver;
import com.linkedin.datahub.graphql.resolvers.embed.UpdateEmbedResolver;
import com.linkedin.datahub.graphql.resolvers.entity.EntityExistsResolver;
import com.linkedin.datahub.graphql.resolvers.entity.EntityPrivilegesResolver;
import com.linkedin.datahub.graphql.resolvers.entity.versioning.LinkAssetVersionResolver;
import com.linkedin.datahub.graphql.resolvers.entity.versioning.UnlinkAssetVersionResolver;
import com.linkedin.datahub.graphql.resolvers.entity.versioning.VersionPropertiesIsHeadResolver;
import com.linkedin.datahub.graphql.resolvers.entity.versioning.VersionSnapshotResolvers;
import com.linkedin.datahub.graphql.resolvers.file.CreateDataHubFileResolver;
import com.linkedin.datahub.graphql.resolvers.files.GetPresignedUploadUrlResolver;
import com.linkedin.datahub.graphql.resolvers.form.BatchAssignFormResolver;
import com.linkedin.datahub.graphql.resolvers.form.BatchRemoveFormResolver;
import com.linkedin.datahub.graphql.resolvers.form.CreateDynamicFormAssignmentResolver;
import com.linkedin.datahub.graphql.resolvers.form.CreateFormResolver;
import com.linkedin.datahub.graphql.resolvers.form.DeleteFormResolver;
import com.linkedin.datahub.graphql.resolvers.form.IsFormAssignedToMeResolver;
import com.linkedin.datahub.graphql.resolvers.form.SubmitFormPromptResolver;
import com.linkedin.datahub.graphql.resolvers.form.UpdateFormResolver;
import com.linkedin.datahub.graphql.resolvers.form.VerifyFormResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.AddRelatedTermsResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.CreateGlossaryNodeResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.CreateGlossaryTermResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.CreateGlossaryTermVersionResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.DeleteGlossaryEntityResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.GetRootGlossaryNodesResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.GetRootGlossaryTermsResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.GlossaryChildrenSearchResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.GlossaryNodeChildrenCountResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.ParentNodesResolver;
import com.linkedin.datahub.graphql.resolvers.glossary.RemoveRelatedTermsResolver;
import com.linkedin.datahub.graphql.resolvers.group.AddGroupMembersResolver;
import com.linkedin.datahub.graphql.resolvers.group.CreateGroupResolver;
import com.linkedin.datahub.graphql.resolvers.group.EntityCountsResolver;
import com.linkedin.datahub.graphql.resolvers.group.ListGroupsResolver;
import com.linkedin.datahub.graphql.resolvers.group.RemoveGroupMembersResolver;
import com.linkedin.datahub.graphql.resolvers.group.RemoveGroupResolver;
import com.linkedin.datahub.graphql.resolvers.health.EntityHealthResolver;
import com.linkedin.datahub.graphql.resolvers.incident.EntityIncidentsResolver;
import com.linkedin.datahub.graphql.resolvers.incident.RaiseIncidentResolver;
import com.linkedin.datahub.graphql.resolvers.incident.UpdateIncidentResolver;
import com.linkedin.datahub.graphql.resolvers.incident.UpdateIncidentStatusResolver;
import com.linkedin.datahub.graphql.resolvers.incident.UpsertIncidentResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.CancelIngestionExecutionRequestResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.CreateIngestionExecutionRequestResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.CreateTestConnectionRequestResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.GetLatestSuccessfulExecutionRequestResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.IngestionSourceExecutionRequestsResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.ListExecutionRequestsResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.execution.RollbackIngestionResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.secret.CreateSecretResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.secret.DeleteSecretResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.secret.GetSecretValuesResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.secret.ListSecretsResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.secret.UpdateSecretResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.source.DeleteIngestionSourceResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.source.ListIngestionSourcesResolver;
import com.linkedin.datahub.graphql.resolvers.ingest.source.UpsertIngestionSourceResolver;
import com.linkedin.datahub.graphql.resolvers.jobs.EntityRunsResolver;
import com.linkedin.datahub.graphql.resolvers.jobs.ExecutionRunsResolver;
import com.linkedin.datahub.graphql.resolvers.lifecycle.ListLifecycleStagesResolver;
import com.linkedin.datahub.graphql.resolvers.lifecycle.SetLifecycleStageResolver;
import com.linkedin.datahub.graphql.resolvers.lineage.UpdateLineageResolver;
import com.linkedin.datahub.graphql.resolvers.load.AspectResolver;
import com.linkedin.datahub.graphql.resolvers.load.BatchGetEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.load.DashboardStatsSummaryBatchLoader;
import com.linkedin.datahub.graphql.resolvers.load.DashboardUsageBucketsBatchLoader;
import com.linkedin.datahub.graphql.resolvers.load.DatasetStatsSummaryBatchLoader;
import com.linkedin.datahub.graphql.resolvers.load.EntityHealthBatchLoader;
import com.linkedin.datahub.graphql.resolvers.load.EntityLineageResultResolver;
import com.linkedin.datahub.graphql.resolvers.load.EntityRelationshipsResultResolver;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeBatchResolver;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeResolver;
import com.linkedin.datahub.graphql.resolvers.load.GlossaryNodeChildrenCountBatchLoader;
import com.linkedin.datahub.graphql.resolvers.load.LoadableTypeBatchResolver;
import com.linkedin.datahub.graphql.resolvers.load.LoadableTypeResolver;
import com.linkedin.datahub.graphql.resolvers.load.OmitUnrepresentableEntities;
import com.linkedin.datahub.graphql.resolvers.load.OwnerTypeBatchResolver;
import com.linkedin.datahub.graphql.resolvers.load.OwnerTypeResolver;
import com.linkedin.datahub.graphql.resolvers.load.TimeSeriesAspectResolver;
import com.linkedin.datahub.graphql.resolvers.load.TimeseriesAspectBatchLoader;
import com.linkedin.datahub.graphql.resolvers.logical.CreateLogicalModelResolver;
import com.linkedin.datahub.graphql.resolvers.logical.LinkPhysicalChildResolver;
import com.linkedin.datahub.graphql.resolvers.logical.SetLogicalParentResolver;
import com.linkedin.datahub.graphql.resolvers.logical.UnlinkPhysicalChildResolver;
import com.linkedin.datahub.graphql.resolvers.logical.UpdateLogicalModelSchemaResolver;
import com.linkedin.datahub.graphql.resolvers.marketplace.DataProductChildrenResolver;
import com.linkedin.datahub.graphql.resolvers.marketplace.GetRootDataProductsResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.GetRootMetricsResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.GetSemanticModelsResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.ListSemanticModelEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.MetricChildMetricsResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.ParentMetricsResolver;
import com.linkedin.datahub.graphql.resolvers.metrics.SemanticModelMetricsResolver;
import com.linkedin.datahub.graphql.resolvers.module.DeletePageModuleResolver;
import com.linkedin.datahub.graphql.resolvers.module.UpsertPageModuleResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddLinkResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddOwnerResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddOwnersResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddTagResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddTagsResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddTermResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.AddTermsResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchAddOwnersResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchAddTagsResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchAddTermsResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchRemoveOwnersResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchRemoveTagsResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchRemoveTermsResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchSetDomainResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchUpdateDeprecationResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.BatchUpdateSoftDeletedResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.MoveDataProductResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.MoveDomainResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.MutableTypeBatchResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.MutableTypeResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.PatchEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.PatchEntityResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.RemoveLinkResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.RemoveOwnerResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.RemoveTagResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.RemoveTermResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpdateDescriptionResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpdateDisplayPropertiesResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpdateLinkResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpdateNameResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpdateParentNodeResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpdateUserSettingResolver;
import com.linkedin.datahub.graphql.resolvers.mutate.UpsertLinkResolver;
import com.linkedin.datahub.graphql.resolvers.operation.ReportOperationResolver;
import com.linkedin.datahub.graphql.resolvers.ownership.CreateOwnershipTypeResolver;
import com.linkedin.datahub.graphql.resolvers.ownership.DeleteOwnershipTypeResolver;
import com.linkedin.datahub.graphql.resolvers.ownership.ListOwnershipTypesResolver;
import com.linkedin.datahub.graphql.resolvers.ownership.UpdateOwnershipTypeResolver;
import com.linkedin.datahub.graphql.resolvers.policy.DeletePolicyResolver;
import com.linkedin.datahub.graphql.resolvers.policy.GetGrantedPrivilegesResolver;
import com.linkedin.datahub.graphql.resolvers.policy.ListPoliciesResolver;
import com.linkedin.datahub.graphql.resolvers.policy.UpsertPolicyResolver;
import com.linkedin.datahub.graphql.resolvers.post.CreatePostResolver;
import com.linkedin.datahub.graphql.resolvers.post.DeletePostResolver;
import com.linkedin.datahub.graphql.resolvers.post.ListPostsResolver;
import com.linkedin.datahub.graphql.resolvers.post.UpdatePostResolver;
import com.linkedin.datahub.graphql.resolvers.query.CreateQueryResolver;
import com.linkedin.datahub.graphql.resolvers.query.DeleteQueryResolver;
import com.linkedin.datahub.graphql.resolvers.query.ListQueriesResolver;
import com.linkedin.datahub.graphql.resolvers.query.UpdateQueryResolver;
import com.linkedin.datahub.graphql.resolvers.recommendation.ListRecommendationsResolver;
import com.linkedin.datahub.graphql.resolvers.role.AcceptRoleResolver;
import com.linkedin.datahub.graphql.resolvers.role.BatchAssignRoleResolver;
import com.linkedin.datahub.graphql.resolvers.role.CreateInviteTokenResolver;
import com.linkedin.datahub.graphql.resolvers.role.GetInviteTokenResolver;
import com.linkedin.datahub.graphql.resolvers.role.ListRolesResolver;
import com.linkedin.datahub.graphql.resolvers.search.AggregateAcrossEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.search.AutoCompleteForMultipleResolver;
import com.linkedin.datahub.graphql.resolvers.search.AutoCompleteResolver;
import com.linkedin.datahub.graphql.resolvers.search.GetQuickFiltersResolver;
import com.linkedin.datahub.graphql.resolvers.search.ScrollAcrossEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.search.ScrollAcrossLineageResolver;
import com.linkedin.datahub.graphql.resolvers.search.SearchAcrossEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.search.SearchAcrossLineageCountsResolver;
import com.linkedin.datahub.graphql.resolvers.search.SearchAcrossLineageResolver;
import com.linkedin.datahub.graphql.resolvers.search.SearchResolver;
import com.linkedin.datahub.graphql.resolvers.search.template.CreateSearchTemplateResolver;
import com.linkedin.datahub.graphql.resolvers.search.template.DeleteSearchTemplateResolver;
import com.linkedin.datahub.graphql.resolvers.search.template.GetSearchTemplateResolver;
import com.linkedin.datahub.graphql.resolvers.search.template.ListSearchTemplatesResolver;
import com.linkedin.datahub.graphql.resolvers.search.template.UpdateSearchTemplateResolver;
import com.linkedin.datahub.graphql.resolvers.settings.applications.UpdateApplicationsSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.asset.UpdateAssetSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.docPropagation.DocPropagationSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.docPropagation.UpdateDocPropagationSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.homePage.GlobalHomePageSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.mcp.McpSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.mcp.UpdateMcpSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.user.UpdateCorpUserLocaleSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.user.UpdateCorpUserViewsSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.user.UpdateUserHomePageSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.view.GlobalViewsSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.settings.view.UpdateGlobalViewsSettingsResolver;
import com.linkedin.datahub.graphql.resolvers.siblings.SiblingGroupsResolver;
import com.linkedin.datahub.graphql.resolvers.siblings.SiblingsSearchResolver;
import com.linkedin.datahub.graphql.resolvers.step.BatchGetStepStatesResolver;
import com.linkedin.datahub.graphql.resolvers.step.BatchUpdateStepStatesResolver;
import com.linkedin.datahub.graphql.resolvers.structuredproperties.CreateStructuredPropertyResolver;
import com.linkedin.datahub.graphql.resolvers.structuredproperties.DeleteStructuredPropertyResolver;
import com.linkedin.datahub.graphql.resolvers.structuredproperties.RemoveStructuredPropertiesResolver;
import com.linkedin.datahub.graphql.resolvers.structuredproperties.UpdateStructuredPropertyResolver;
import com.linkedin.datahub.graphql.resolvers.structuredproperties.UpsertStructuredPropertiesResolver;
import com.linkedin.datahub.graphql.resolvers.tag.CreateTagResolver;
import com.linkedin.datahub.graphql.resolvers.tag.DeleteTagResolver;
import com.linkedin.datahub.graphql.resolvers.tag.SetTagColorResolver;
import com.linkedin.datahub.graphql.resolvers.template.DeletePageTemplateResolver;
import com.linkedin.datahub.graphql.resolvers.template.UpsertPageTemplateResolver;
import com.linkedin.datahub.graphql.resolvers.test.CreateTestResolver;
import com.linkedin.datahub.graphql.resolvers.test.DeleteTestResolver;
import com.linkedin.datahub.graphql.resolvers.test.ListTestsResolver;
import com.linkedin.datahub.graphql.resolvers.test.TestResultsResolver;
import com.linkedin.datahub.graphql.resolvers.test.UpdateTestResolver;
import com.linkedin.datahub.graphql.resolvers.timeline.GetSchemaBlameResolver;
import com.linkedin.datahub.graphql.resolvers.timeline.GetSchemaVersionListResolver;
import com.linkedin.datahub.graphql.resolvers.timeline.GetTimelineResolver;
import com.linkedin.datahub.graphql.resolvers.timeseries.TimeseriesCapabilitiesResolver;
import com.linkedin.datahub.graphql.resolvers.type.AspectInterfaceTypeResolver;
import com.linkedin.datahub.graphql.resolvers.type.ClassNameTypeResolver;
import com.linkedin.datahub.graphql.resolvers.type.EntityInterfaceTypeResolver;
import com.linkedin.datahub.graphql.resolvers.type.HyperParameterValueTypeResolver;
import com.linkedin.datahub.graphql.resolvers.type.PlatformSchemaUnionTypeResolver;
import com.linkedin.datahub.graphql.resolvers.type.PropertyValueResolver;
import com.linkedin.datahub.graphql.resolvers.type.ResolvedActorResolver;
import com.linkedin.datahub.graphql.resolvers.type.ResultsTypeResolver;
import com.linkedin.datahub.graphql.resolvers.type.TimeSeriesAspectInterfaceTypeResolver;
import com.linkedin.datahub.graphql.resolvers.user.CreateNativeUserResetTokenResolver;
import com.linkedin.datahub.graphql.resolvers.user.ListUsersResolver;
import com.linkedin.datahub.graphql.resolvers.user.RemoveUserResolver;
import com.linkedin.datahub.graphql.resolvers.user.SearchUsersResolver;
import com.linkedin.datahub.graphql.resolvers.user.UpdateUserStatusResolver;
import com.linkedin.datahub.graphql.resolvers.versioning.VersionsSearchResolver;
import com.linkedin.datahub.graphql.resolvers.view.CreateViewResolver;
import com.linkedin.datahub.graphql.resolvers.view.DeleteViewResolver;
import com.linkedin.datahub.graphql.resolvers.view.ListGlobalViewsResolver;
import com.linkedin.datahub.graphql.resolvers.view.ListMyViewsResolver;
import com.linkedin.datahub.graphql.resolvers.view.UpdateViewResolver;
import com.linkedin.datahub.graphql.types.BrowsableEntityType;
import com.linkedin.datahub.graphql.types.EntityType;
import com.linkedin.datahub.graphql.types.LoadableType;
import com.linkedin.datahub.graphql.types.SearchableEntityType;
import com.linkedin.datahub.graphql.types.api.ApiType;
import com.linkedin.datahub.graphql.types.application.ApplicationType;
import com.linkedin.datahub.graphql.types.aspect.AspectType;
import com.linkedin.datahub.graphql.types.assertion.AssertionType;
import com.linkedin.datahub.graphql.types.auth.AccessTokenMetadataType;
import com.linkedin.datahub.graphql.types.businessattribute.BusinessAttributeType;
import com.linkedin.datahub.graphql.types.chart.ChartType;
import com.linkedin.datahub.graphql.types.common.mappers.FabricTypeMapper;
import com.linkedin.datahub.graphql.types.common.mappers.OperationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.datahub.graphql.types.connection.DataHubConnectionType;
import com.linkedin.datahub.graphql.types.container.ContainerType;
import com.linkedin.datahub.graphql.types.corpgroup.CorpGroupType;
import com.linkedin.datahub.graphql.types.corpuser.CorpUserType;
import com.linkedin.datahub.graphql.types.customfabrictype.CustomFabricTypeType;
import com.linkedin.datahub.graphql.types.dashboard.DashboardType;
import com.linkedin.datahub.graphql.types.dataflow.DataFlowType;
import com.linkedin.datahub.graphql.types.datajob.DataJobType;
import com.linkedin.datahub.graphql.types.dataplatform.DataPlatformType;
import com.linkedin.datahub.graphql.types.dataplatforminstance.DataPlatformInstanceType;
import com.linkedin.datahub.graphql.types.dataprocessinst.DataProcessInstanceType;
import com.linkedin.datahub.graphql.types.dataprocessinst.mappers.DataProcessInstanceRunEventMapper;
import com.linkedin.datahub.graphql.types.dataproduct.DataProductType;
import com.linkedin.datahub.graphql.types.dataset.DatasetType;
import com.linkedin.datahub.graphql.types.dataset.VersionedDatasetType;
import com.linkedin.datahub.graphql.types.dataset.mappers.DatasetProfileMapper;
import com.linkedin.datahub.graphql.types.datatype.DataTypeType;
import com.linkedin.datahub.graphql.types.domain.DomainType;
import com.linkedin.datahub.graphql.types.entitytype.EntityTypeType;
import com.linkedin.datahub.graphql.types.ermodelrelationship.CreateERModelRelationshipResolver;
import com.linkedin.datahub.graphql.types.ermodelrelationship.ERModelRelationshipType;
import com.linkedin.datahub.graphql.types.ermodelrelationship.UpdateERModelRelationshipResolver;
import com.linkedin.datahub.graphql.types.file.DataHubFileType;
import com.linkedin.datahub.graphql.types.form.FormType;
import com.linkedin.datahub.graphql.types.generic.GenericEntityType;
import com.linkedin.datahub.graphql.types.glossary.GlossaryNodeType;
import com.linkedin.datahub.graphql.types.glossary.GlossaryTermType;
import com.linkedin.datahub.graphql.types.incident.IncidentType;
import com.linkedin.datahub.graphql.types.ingestion.ExecutionRequestType;
import com.linkedin.datahub.graphql.types.ingestion.IngestionSourceType;
import com.linkedin.datahub.graphql.types.knowledge.DocumentType;
import com.linkedin.datahub.graphql.types.lifecycle.LifecycleStageGraphType;
import com.linkedin.datahub.graphql.types.metric.MetricType;
import com.linkedin.datahub.graphql.types.mlmodel.MLFeatureTableType;
import com.linkedin.datahub.graphql.types.mlmodel.MLFeatureType;
import com.linkedin.datahub.graphql.types.mlmodel.MLModelGroupType;
import com.linkedin.datahub.graphql.types.mlmodel.MLModelType;
import com.linkedin.datahub.graphql.types.mlmodel.MLPrimaryKeyType;
import com.linkedin.datahub.graphql.types.module.PageModuleType;
import com.linkedin.datahub.graphql.types.notebook.NotebookType;
import com.linkedin.datahub.graphql.types.ownership.OwnershipType;
import com.linkedin.datahub.graphql.types.policy.DataHubPolicyType;
import com.linkedin.datahub.graphql.types.post.PostType;
import com.linkedin.datahub.graphql.types.query.QueryType;
import com.linkedin.datahub.graphql.types.repository.RepositoryType;
import com.linkedin.datahub.graphql.types.restricted.RestrictedType;
import com.linkedin.datahub.graphql.types.role.DataHubRoleType;
import com.linkedin.datahub.graphql.types.rolemetadata.RoleType;
import com.linkedin.datahub.graphql.types.schemafield.SchemaFieldType;
import com.linkedin.datahub.graphql.types.semanticmodel.SemanticModelType;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertyType;
import com.linkedin.datahub.graphql.types.tag.TagType;
import com.linkedin.datahub.graphql.types.template.PageTemplateType;
import com.linkedin.datahub.graphql.types.test.TestType;
import com.linkedin.datahub.graphql.types.versioning.VersionSetType;
import com.linkedin.datahub.graphql.types.view.DataHubViewType;
import com.linkedin.datahub.graphql.util.AspectUtils;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.client.UsageStatsJavaClient;
import com.linkedin.metadata.config.*;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.config.telemetry.TelemetryConfiguration;
import com.linkedin.metadata.connection.ConnectionService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.graph.SiblingGraphService;
import com.linkedin.metadata.ingestion.IngestionCliVersionMatrixService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.recommendation.RecommendationsService;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.service.ApplicationService;
import com.linkedin.metadata.service.AssertionService;
import com.linkedin.metadata.service.BusinessAttributeService;
import com.linkedin.metadata.service.DataHubFileService;
import com.linkedin.metadata.service.DataProductService;
import com.linkedin.metadata.service.DocumentService;
import com.linkedin.metadata.service.ERModelRelationshipService;
import com.linkedin.metadata.service.FormService;
import com.linkedin.metadata.service.IncidentService;
import com.linkedin.metadata.service.LineageService;
import com.linkedin.metadata.service.OwnershipTypeService;
import com.linkedin.metadata.service.PageModuleService;
import com.linkedin.metadata.service.PageTemplateService;
import com.linkedin.metadata.service.ProductUpdateService;
import com.linkedin.metadata.service.QueryService;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.metadata.service.SettingsService;
import com.linkedin.metadata.service.ViewService;
import com.linkedin.metadata.timeline.TimelineService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageClient;
import com.linkedin.metadata.version.GitVersion;
import graphql.execution.DataFetcherResult;
import graphql.language.InterfaceTypeDefinition;
import graphql.language.ObjectTypeExtensionDefinition;
import graphql.language.TypeName;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import graphql.schema.StaticDataFetcher;
import graphql.schema.TypeResolver;
import graphql.schema.idl.RuntimeWiring;
import graphql.schema.idl.SchemaParser;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.services.RestrictedService;
import io.datahubproject.metadata.services.SecretService;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.io.IOUtils;
import org.dataloader.BatchLoaderContextProvider;
import org.dataloader.CacheKey;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderOptions;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * A {@link GraphQLEngine} configured to provide access to the entities and aspects on the GMS
 * graph.
 */
@Slf4j
@Getter
public class GmsGraphQLEngine {

  private final EntityClient entityClient;
  private final SystemEntityClient systemEntityClient;
  private final OperationContext systemOperationContext;
  private final GraphClient graphClient;
  private final UsageStatsJavaClient usageClient;
  private final SiblingGraphService siblingGraphService;

  private final EntityService entityService;
  private final AnalyticsService analyticsService;
  private final RecommendationsService recommendationsService;
  private final EntityRegistry entityRegistry;
  private final StatefulTokenService statefulTokenService;
  private final SecretService secretService;
  private final GitVersion gitVersion;
  private final boolean supportsImpactAnalysis;
  private final TimeseriesAspectService timeseriesAspectService;
  private final EntitySearchService entitySearchService;
  private final TimelineService timelineService;
  private final NativeUserService nativeUserService;
  private final GroupService groupService;
  private final RoleService roleService;
  private final InviteTokenService inviteTokenService;
  private final PostService postService;
  private final SettingsService settingsService;
  private final ProductUpdateService productUpdateService;
  private final ViewService viewService;
  private final SearchTemplateService searchTemplateService;
  private final OwnershipTypeService ownershipTypeService;
  private final LineageService lineageService;
  private final QueryService queryService;
  private final DataProductService dataProductService;
  private final ERModelRelationshipService erModelRelationshipService;
  private final FormService formService;
  private final IncidentService incidentService;
  private final RestrictedService restrictedService;
  private ConnectionService connectionService;
  private AssertionService assertionService;
  private final DocumentService documentService;
  private final com.linkedin.metadata.service.docimport.DocumentImportService documentImportService;
  private final EntityVersioningService entityVersioningService;
  private final ApplicationService applicationService;
  private final PageTemplateService pageTemplateService;
  private final PageModuleService pageModuleService;
  private final DataHubFileService dataHubFileService;

  private final BusinessAttributeService businessAttributeService;
  private final FeatureFlags featureFlags;

  private final IngestionConfiguration ingestionConfiguration;
  private final IngestionCliVersionMatrixService ingestionCliVersionMatrixService;
  private final AuthenticationConfiguration authenticationConfiguration;
  private final AuthorizationConfiguration authorizationConfiguration;
  private final VisualConfiguration visualConfiguration;
  private final TelemetryConfiguration telemetryConfiguration;
  private final TestsConfiguration testsConfiguration;
  private final DataHubConfiguration datahubConfiguration;
  private final ViewsConfiguration viewsConfiguration;
  private final SearchBarConfiguration searchBarConfiguration;
  private final SearchCardConfiguration searchCardConfiguration;
  private final SearchFlagsConfiguration searchFlagsConfiguration;
  private final SearchQuickFiltersConfiguration searchQuickFiltersConfiguration;
  private final Integer searchDefaultMaxAggValues;
  private final HomePageConfiguration homePageConfiguration;
  private final ChromeExtensionConfiguration chromeExtensionConfiguration;
  private final SemanticSearchConfiguration semanticSearchConfiguration;
  private final boolean entityIndexV3Enabled;
  private final boolean searchTemplatesEnabled;
  @Nullable private final EntityIndexConfiguration entityIndexConfiguration;

  private final DatasetType datasetType;

  private final RoleType roleType;

  private final CorpUserType corpUserType;
  private final CorpGroupType corpGroupType;
  private final ChartType chartType;
  private final DashboardType dashboardType;
  private final DataPlatformType dataPlatformType;
  private final TagType tagType;
  private final MLModelType mlModelType;
  private final MLModelGroupType mlModelGroupType;
  private final MLFeatureType mlFeatureType;
  private final MLFeatureTableType mlFeatureTableType;
  private final MLPrimaryKeyType mlPrimaryKeyType;
  private final DataFlowType dataFlowType;
  private final DataJobType dataJobType;
  private final GlossaryTermType glossaryTermType;
  private final GlossaryNodeType glossaryNodeType;
  private final AspectType aspectType;
  private final DataHubConnectionType connectionType;
  private final ContainerType containerType;
  private final DomainType domainType;
  private final DocumentType documentType;
  private final MetricType metricType;
  private final SemanticModelType semanticModelType;
  private final NotebookType notebookType;
  private final AssertionType assertionType;
  private final VersionedDatasetType versionedDatasetType;
  private final DataPlatformInstanceType dataPlatformInstanceType;
  private final AccessTokenMetadataType accessTokenMetadataType;
  private final TestType testType;
  private final DataHubPolicyType dataHubPolicyType;
  private final DataHubRoleType dataHubRoleType;
  private final SchemaFieldType schemaFieldType;
  private final ERModelRelationshipType erModelRelationshipType;
  private final DataHubViewType dataHubViewType;
  private final QueryType queryType;
  private final DataProductType dataProductType;
  private final ApplicationType applicationType;
  private final ApiType apiType;
  private final RepositoryType repositoryType;
  private final OwnershipType ownershipType;
  private final StructuredPropertyType structuredPropertyType;
  private final CustomFabricTypeType customFabricTypeType;
  private final DataTypeType dataTypeType;
  private final EntityTypeType entityTypeType;
  private final FormType formType;
  private final IncidentType incidentType;
  private final RestrictedType restrictedType;
  private final PostType postType;
  private final DataProcessInstanceType dataProcessInstanceType;
  private final VersionSetType versionSetType;
  private final IngestionSourceType ingestionSourceType;
  private final ExecutionRequestType executionRequestType;
  private final PageTemplateType dataHubPageTemplateType;
  private final PageModuleType dataHubPageModuleType;
  private final DataHubFileType dataHubFileType;
  private final GenericEntityType genericEntityType;

  private final GraphQLConfiguration graphQLConfiguration;
  private final MetricUtils metricUtils;

  private final ObjectStorageClient objectStorageClient;

  private final BusinessAttributeType businessAttributeType;
  private final LifecycleStageGraphType lifecycleStageGraphType;

  /** A list of GraphQL Plugins that extend the core engine */
  private final List<GmsGraphQLPlugin> graphQLPlugins;

  /** Configures the graph objects that can be fetched primary key. */
  public final List<EntityType<?, ?>> entityTypes;

  /** Configures all graph objects */
  public final List<LoadableType<?, ?>> loadableTypes;

  /** Configures the graph objects for owner */
  public final List<LoadableType<?, ?>> ownerTypes;

  /** Configures the graph objects that can be searched. */
  public final List<SearchableEntityType<?, ?>> searchableTypes;

  /** Configures the graph objects that can be browsed. */
  public final List<BrowsableEntityType<?, ?>> browsableTypes;

  public GmsGraphQLEngine(final GmsGraphQLEngineArgs args) {
    this.graphQLPlugins = List.of(new SemanticSearchPlugin());

    this.graphQLPlugins.forEach(plugin -> plugin.init(args));

    this.entityClient = args.entityClient;
    this.systemEntityClient = args.systemEntityClient;
    this.systemOperationContext = args.systemOperationContext;
    this.incidentService = new IncidentService(this.systemEntityClient);
    this.graphClient = args.graphClient;
    this.usageClient = args.usageClient;
    this.siblingGraphService = args.siblingGraphService;

    this.analyticsService = args.analyticsService;
    this.entityService = args.entityService;
    this.recommendationsService = args.recommendationsService;
    this.statefulTokenService = args.statefulTokenService;
    this.secretService = args.secretService;
    this.entityRegistry = args.entityRegistry;
    this.gitVersion = args.gitVersion;
    this.supportsImpactAnalysis = args.supportsImpactAnalysis;
    this.timeseriesAspectService = args.timeseriesAspectService;
    this.entitySearchService = args.entitySearchService;
    this.timelineService = args.timelineService;
    this.nativeUserService = args.nativeUserService;
    this.groupService = args.groupService;
    this.roleService = args.roleService;
    this.inviteTokenService = args.inviteTokenService;
    this.postService = args.postService;
    this.viewService = args.viewService;
    this.searchTemplateService = args.searchTemplateService;
    this.ownershipTypeService = args.ownershipTypeService;
    this.settingsService = args.settingsService;
    this.productUpdateService =
        new ProductUpdateService(
            args.featureFlags.getProductUpdatesJsonUrl(),
            args.featureFlags.getProductUpdatesJsonFallbackResource());
    this.lineageService = args.lineageService;
    this.queryService = args.queryService;
    this.erModelRelationshipService = args.erModelRelationshipService;
    this.dataProductService = args.dataProductService;
    this.applicationService = args.applicationService;
    this.pageTemplateService = args.pageTemplateService;
    this.pageModuleService = args.pageModuleService;
    this.dataHubFileService = args.dataHubFileService;
    this.formService = args.formService;
    this.restrictedService = args.restrictedService;
    this.connectionService = args.connectionService;
    this.assertionService = args.assertionService;
    this.documentService = args.documentService;
    this.documentImportService = args.documentImportService;
    this.entityVersioningService = args.entityVersioningService;

    this.businessAttributeService = args.businessAttributeService;
    this.ingestionConfiguration = Objects.requireNonNull(args.ingestionConfiguration);
    this.ingestionCliVersionMatrixService =
        Objects.requireNonNull(args.ingestionCliVersionMatrixService);
    this.authenticationConfiguration = Objects.requireNonNull(args.authenticationConfiguration);
    this.authorizationConfiguration = Objects.requireNonNull(args.authorizationConfiguration);
    this.visualConfiguration = args.visualConfiguration;
    this.telemetryConfiguration = args.telemetryConfiguration;
    this.testsConfiguration = args.testsConfiguration;
    this.datahubConfiguration = args.datahubConfiguration;
    this.viewsConfiguration = args.viewsConfiguration;
    this.searchBarConfiguration = args.searchBarConfiguration;
    this.searchCardConfiguration = args.searchCardConfiguration;
    this.searchFlagsConfiguration = args.searchFlagsConfiguration;
    this.searchQuickFiltersConfiguration = args.searchQuickFiltersConfiguration;
    this.searchDefaultMaxAggValues = args.searchDefaultMaxAggValues;
    this.homePageConfiguration = args.homePageConfiguration;
    this.featureFlags = args.featureFlags;
    this.chromeExtensionConfiguration = args.chromeExtensionConfiguration;
    this.semanticSearchConfiguration = args.semanticSearchConfiguration;
    this.entityIndexV3Enabled = args.entityIndexV3Enabled;
    this.searchTemplatesEnabled = args.searchTemplatesEnabled;
    this.entityIndexConfiguration = args.entityIndexConfiguration;

    this.datasetType = new DatasetType(entityClient);
    this.roleType = new RoleType(entityClient);
    this.corpUserType = new CorpUserType(entityClient, featureFlags);
    this.corpGroupType = new CorpGroupType(entityClient);
    this.chartType = new ChartType(entityClient);
    this.dashboardType = new DashboardType(entityClient);
    this.dataPlatformType = new DataPlatformType(entityClient);
    this.tagType = new TagType(entityClient);
    this.mlModelType = new MLModelType(entityClient);
    this.mlModelGroupType = new MLModelGroupType(entityClient);
    this.mlFeatureType = new MLFeatureType(entityClient);
    this.mlFeatureTableType = new MLFeatureTableType(entityClient);
    this.mlPrimaryKeyType = new MLPrimaryKeyType(entityClient);
    this.dataFlowType = new DataFlowType(entityClient);
    this.dataJobType = new DataJobType(entityClient);
    this.glossaryTermType = new GlossaryTermType(entityClient);
    this.glossaryNodeType = new GlossaryNodeType(entityClient);
    this.aspectType = new AspectType(entityClient);
    this.connectionType = new DataHubConnectionType(entityClient, secretService);
    this.containerType = new ContainerType(entityClient);
    this.domainType = new DomainType(entityClient);
    this.documentType = new DocumentType(entityClient);
    this.metricType = new MetricType(entityClient);
    this.semanticModelType = new SemanticModelType(entityClient);
    this.notebookType = new NotebookType(entityClient);
    this.assertionType = new AssertionType(entityClient);
    this.versionedDatasetType = new VersionedDatasetType(entityClient);
    this.dataPlatformInstanceType = new DataPlatformInstanceType(entityClient);
    this.accessTokenMetadataType = new AccessTokenMetadataType(entityClient);
    this.testType = new TestType(entityClient);
    this.dataHubPolicyType = new DataHubPolicyType(entityClient);
    this.dataHubRoleType = new DataHubRoleType(entityClient);
    this.schemaFieldType = new SchemaFieldType(entityClient, featureFlags);
    this.erModelRelationshipType = new ERModelRelationshipType(entityClient, featureFlags);
    this.dataHubViewType = new DataHubViewType(entityClient);
    this.queryType = new QueryType(entityClient);
    this.dataProductType = new DataProductType(entityClient);
    this.applicationType = new ApplicationType(entityClient);
    this.apiType = new ApiType(entityClient);
    this.repositoryType = new RepositoryType(entityClient);
    this.ownershipType = new OwnershipType(entityClient);
    this.structuredPropertyType = new StructuredPropertyType(entityClient);
    this.customFabricTypeType = new CustomFabricTypeType(entityClient);
    this.dataTypeType = new DataTypeType(entityClient);
    this.entityTypeType = new EntityTypeType(entityClient);
    this.formType = new FormType(entityClient);
    this.incidentType = new IncidentType(entityClient);
    this.restrictedType = new RestrictedType(entityClient, restrictedService);
    this.postType = new PostType(entityClient);
    this.dataProcessInstanceType = new DataProcessInstanceType(entityClient, featureFlags);
    this.versionSetType = new VersionSetType(entityClient);
    this.ingestionSourceType = new IngestionSourceType(entityClient);
    this.executionRequestType = new ExecutionRequestType(entityClient);
    this.dataHubPageTemplateType = new PageTemplateType(entityClient);
    this.dataHubPageModuleType = new PageModuleType(entityClient);
    this.dataHubFileType = new DataHubFileType(entityClient);
    this.genericEntityType = new GenericEntityType(entityClient);
    this.graphQLConfiguration = args.graphQLConfiguration;
    this.metricUtils = args.metricUtils;
    this.objectStorageClient = args.objectStorageClient;

    this.businessAttributeType = new BusinessAttributeType(entityClient);
    this.lifecycleStageGraphType = new LifecycleStageGraphType(entityClient);
    // Init Lists
    this.entityTypes =
        new ArrayList<>(
            ImmutableList.of(
                datasetType,
                roleType,
                corpUserType,
                corpGroupType,
                dataPlatformType,
                chartType,
                dashboardType,
                tagType,
                mlModelType,
                mlModelGroupType,
                mlFeatureType,
                mlFeatureTableType,
                mlPrimaryKeyType,
                dataFlowType,
                dataJobType,
                glossaryTermType,
                glossaryNodeType,
                connectionType,
                containerType,
                notebookType,
                domainType,
                documentType,
                metricType,
                semanticModelType,
                assertionType,
                versionedDatasetType,
                dataPlatformInstanceType,
                accessTokenMetadataType,
                testType,
                dataHubPolicyType,
                dataHubRoleType,
                schemaFieldType,
                erModelRelationshipType,
                dataHubViewType,
                queryType,
                dataProductType,
                ownershipType,
                structuredPropertyType,
                customFabricTypeType,
                dataTypeType,
                entityTypeType,
                formType,
                incidentType,
                postType,
                versionSetType,
                restrictedType,
                businessAttributeType,
                dataProcessInstanceType,
                applicationType,
                apiType,
                repositoryType,
                executionRequestType,
                dataHubPageTemplateType,
                dataHubPageModuleType,
                dataHubFileType,
                genericEntityType));
    this.loadableTypes = new ArrayList<>(entityTypes);
    this.loadableTypes.add(ingestionSourceType);
    this.loadableTypes.add(lifecycleStageGraphType);
    // Extend loadable types with types from the plugins
    // This allows us to offer search and browse capabilities out of the box for
    // those types
    for (GmsGraphQLPlugin plugin : this.graphQLPlugins) {
      this.entityTypes.addAll(plugin.getEntityTypes());
      Collection<? extends LoadableType<?, ?>> pluginLoadableTypes = plugin.getLoadableTypes();
      if (pluginLoadableTypes != null) {
        this.loadableTypes.addAll(pluginLoadableTypes);
      }
    }
    this.ownerTypes = ImmutableList.of(corpUserType, corpGroupType);
    this.searchableTypes =
        loadableTypes.stream()
            .filter(type -> (type instanceof SearchableEntityType<?, ?>))
            .map(type -> (SearchableEntityType<?, ?>) type)
            .collect(Collectors.toList());
    this.browsableTypes =
        loadableTypes.stream()
            .filter(type -> (type instanceof BrowsableEntityType<?, ?>))
            .map(type -> (BrowsableEntityType<?, ?>) type)
            .collect(Collectors.toList());
  }

  /**
   * Returns a {@link Supplier} responsible for creating a new {@link DataLoader} from a {@link
   * LoadableType}.
   */
  public static Map<String, Function<QueryContext, DataLoader<?, ?>>> loaderSuppliers(
      final Collection<? extends LoadableType<?, ?>> loadableTypes) {
    return loadableTypes.stream()
        .collect(
            Collectors.toMap(
                LoadableType::name, graphType -> context -> createDataLoader(graphType, context)));
  }

  /**
   * Final call to wire up any extra resolvers the plugin might want to add on
   *
   * @param builder
   */
  private void configurePluginResolvers(final RuntimeWiring.Builder builder) {
    this.graphQLPlugins.forEach(plugin -> plugin.configureExtraResolvers(builder, this));
  }

  public void configureRuntimeWiring(final RuntimeWiring.Builder builder) {
    configureQueryResolvers(builder);
    configureMutationResolvers(builder);
    configureLifecycleResolvers(builder);
    configureCustomFabricTypeResolvers(builder);
    configureGenericEntityResolvers(builder);
    configureDatasetResolvers(builder);
    configureCorpUserResolvers(builder);
    configureServiceAccountResolvers(builder);
    configureCorpGroupResolvers(builder);
    configureDashboardResolvers(builder);
    configureNotebookResolvers(builder);
    configureChartResolvers(builder);
    configureTypeResolvers(builder);
    configureTypeExtensions(builder);
    configureTagAssociationResolver(builder);
    configureGlossaryTermAssociationResolver(builder);
    configureDataJobResolvers(builder);
    configureDataFlowResolvers(builder);
    configureMLFeatureTableResolvers(builder);
    configureGlossaryRelationshipResolvers(builder);
    configureIngestionSourceResolvers(builder);
    configureExecutionRequestResolvers(builder);
    configureExecutionRequestInputResolvers(builder);
    configureAnalyticsResolvers(builder);
    configureContainerResolvers(builder);
    configureDataPlatformInstanceResolvers(builder);
    configureGlossaryTermResolvers(builder);
    configureOrganisationRoleResolvers(builder);
    configureGlossaryNodeResolvers(builder);
    configureDomainResolvers(builder);
    configureDocumentResolvers(builder);
    configureDataProductResolvers(builder);
    configureApplicationResolvers(builder);
    configureApiResolvers(builder);
    configureRepositoryResolvers(builder);
    configureAssertionResolvers(builder);
    configureContractResolvers(builder);
    configurePolicyResolvers(builder);
    configureDataProcessInstanceResolvers(builder);
    configureVersionedDatasetResolvers(builder);
    configureAccessAccessTokenMetadataResolvers(builder);
    configureTestResultResolvers(builder);
    configureDataHubRoleResolvers(builder);
    configureSchemaFieldResolvers(builder);
    configureERModelRelationshipResolvers(builder);
    configureEntityPathResolvers(builder);
    configureResolvedAuditStampResolvers(builder);
    configureViewResolvers(builder);
    configureQueryEntityResolvers(builder);
    configureOwnershipTypeResolver(builder);
    configurePluginResolvers(builder);
    configureStructuredPropertyResolvers(builder);
    configureFormResolvers(builder);
    configureIncidentResolvers(builder);
    configureRestrictedResolvers(builder);
    configureRoleResolvers(builder);
    builder.type(
        "GenericEntity",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver()));
    configureBusinessAttributeResolver(builder);
    configureBusinessAttributeAssociationResolver(builder);
    configureConnectionResolvers(builder);
    configureDeprecationResolvers(builder);
    configureMetadataAttributionResolver(builder);
    configureVersionPropertiesResolvers(builder);
    configureVersionSetResolvers(builder);
    configureGenericRelationshipsResolvers(builder);
    configureGlobalHomePageSettingsResolvers(builder);
    configureMcpSettingsResolvers(builder);
    configurePageTemplateResolvers(builder);
    configureDataHubFileResolvers(builder);
    configureAssetSettingsResolver(builder);
    configureMetricResolvers(builder);
    configureSemanticModelResolvers(builder);
  }

  private void configureOrganisationRoleResolvers(RuntimeWiring.Builder builder) {
    builder.type(
        "Role",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver()));
    builder.type(
        "RoleAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "role",
                new LoadableTypeResolver<>(
                    roleType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.RoleAssociation) env.getSource())
                            .getRole()
                            .getUrn())));
    builder.type(
        "RoleUser",
        typeWiring ->
            typeWiring.dataFetcher(
                "user",
                new LoadableTypeResolver<>(
                    corpUserType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.RoleUser) env.getSource())
                            .getUser()
                            .getUrn())));
  }

  public GraphQLEngine.Builder builder() {
    final GraphQLEngine.Builder builder = GraphQLEngine.builder();
    builder
        .addSchema(fileBasedSchema(GMS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(SEARCH_SCHEMA_FILE))
        .addSchema(fileBasedSchema(APP_SCHEMA_FILE))
        .addSchema(fileBasedSchema(APP_SEMANTIC_SCHEMA_FILE))
        .addSchema(fileBasedSchema(AUTH_SCHEMA_FILE))
        .addSchema(fileBasedSchema(ANALYTICS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(RECOMMENDATIONS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(INGESTION_SCHEMA_FILE))
        .addSchema(fileBasedSchema(TIMELINE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(TESTS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(STEPS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(LINEAGE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(SIBLINGS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(PROPERTIES_SCHEMA_FILE))
        .addSchema(fileBasedSchema(FORMS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(COMMON_SCHEMA_FILE))
        .addSchema(fileBasedSchema(LOGICAL_SCHEMA_FILE))
        .addSchema(fileBasedSchema(CONNECTIONS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(ASSERTIONS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(INCIDENTS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(CONTRACTS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(OPERATIONS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(TIMESERIES_SCHEMA_FILE))
        .addSchema(fileBasedSchema(VERSION_SCHEMA_FILE))
        .addSchema(fileBasedSchema(QUERY_SCHEMA_FILE))
        .addSchema(fileBasedSchema(TEMPLATE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(MODULE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(PATCH_SCHEMA_FILE))
        .addSchema(fileBasedSchema(SETTINGS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(MCP_SCHEMA_FILE))
        .addSchema(fileBasedSchema(FILES_SCHEMA_FILE))
        .addSchema(fileBasedSchema(DOCUMENTS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(METRICS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(DATA_PRODUCT_MARKETPLACE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(RUNS_SCHEMA_FILE))
        .addSchema(fileBasedSchema(LIFECYCLE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(CUSTOM_FABRIC_TYPE_SCHEMA_FILE))
        .addSchema(fileBasedSchema(GLOSSARY_VERSION_SCHEMA_FILE))
        .addSchema(fileBasedSchema(DATA_PRODUCT_SCHEMA_FILE))
        .addSchema(fileBasedSchema(API_SCHEMA_FILE))
        .addSchema(fileBasedSchema(REPOSITORY_SCHEMA_FILE));
    interfaceSchemaFiles().forEach(schemaFile -> builder.addSchema(fileBasedSchema(schemaFile)));

    for (GmsGraphQLPlugin plugin : this.graphQLPlugins) {
      List<String> pluginSchemaFiles = plugin.getSchemaFiles();
      if (pluginSchemaFiles != null) {
        pluginSchemaFiles.forEach(schema -> builder.addSchema(fileBasedSchema(schema)));
      }
      Collection<? extends LoadableType<?, ?>> pluginLoadableTypes = plugin.getLoadableTypes();
      if (pluginLoadableTypes != null) {
        pluginLoadableTypes.forEach(
            loadableType -> builder.addDataLoaders(loaderSuppliers(pluginLoadableTypes)));
      }
    }
    builder
        .addDataLoaders(loaderSuppliers(loadableTypes))
        .addDataLoader("Aspect", context -> createDataLoader(aspectType, context))
        .addDataLoader(
            ContainerEntityCountsBatchLoader.LOADER_NAME,
            context -> ContainerEntityCountsBatchLoader.create(entityClient, context))
        .addDataLoader(
            DomainEntityCountsBatchLoader.LOADER_NAME,
            context -> DomainEntityCountsBatchLoader.create(entityClient, context))
        .addDataLoader(
            WeaklyTypedAspectsResolver.LOADER_NAME,
            context ->
                WeaklyTypedAspectsResolver.createDataLoader(entityClient, entityRegistry, context))
        .addDataLoader(
            TimeseriesAspectBatchLoader.LOADER_NAME,
            context ->
                TimeseriesAspectBatchLoader.createDataLoader(timeseriesAspectService, context))
        .addDataLoader(
            GlossaryNodeChildrenCountBatchLoader.LOADER_NAME,
            context -> GlossaryNodeChildrenCountBatchLoader.createDataLoader(entityClient, context))
        .addDataLoader(
            DashboardStatsSummaryBatchLoader.LOADER_NAME,
            context ->
                DashboardStatsSummaryBatchLoader.createDataLoader(timeseriesAspectService, context))
        .addDataLoader(
            DashboardUsageBucketsBatchLoader.LOADER_NAME,
            context ->
                DashboardUsageBucketsBatchLoader.createDataLoader(timeseriesAspectService, context))
        .addDataLoader(
            EntityHealthBatchLoader.LOADER_NAME,
            context ->
                EntityHealthBatchLoader.createDataLoader(
                    this.entityClient,
                    this.graphClient,
                    timeseriesAspectService,
                    this.entitySearchService,
                    context))
        .addDataLoader(
            DatasetStatsSummaryBatchLoader.LOADER_NAME,
            context ->
                DatasetStatsSummaryBatchLoader.createDataLoader(timeseriesAspectService, context))
        .addDataLoader(
            SiblingsSearchBatchLoader.LOADER_NAME,
            context ->
                SiblingsSearchBatchLoader.create(this.entityClient, this.viewService, context))
        .addDataLoader(
            EntityExistsBatchLoader.LOADER_NAME,
            context -> EntityExistsBatchLoader.create(this.entityService, context))
        .addDataLoader(
            VersionSetPropertiesBatchLoader.LOADER_NAME,
            context -> VersionSetPropertiesBatchLoader.create(this.entityClient, context))
        .addDataLoader(
            ParentContainersBatchLoader.LOADER_NAME,
            context -> ParentContainersBatchLoader.create(this.entityClient, context))
        .addDataLoader(
            ParentNodesBatchLoader.LOADER_NAME,
            context -> ParentNodesBatchLoader.create(this.entityClient, context))
        .setGraphQLConfiguration(graphQLConfiguration)
        .setMetricUtils(metricUtils)
        .configureRuntimeWiring(this::configureRuntimeWiring);
    return builder;
  }

  public static List<String> interfaceSchemaFiles() {
    try {
      return Arrays.stream(
              new PathMatchingResourcePatternResolver()
                  .getResources("classpath:" + INTERFACE_SCHEMA_DIRECTORY + "/*.graphql"))
          .map(resource -> INTERFACE_SCHEMA_DIRECTORY + "/" + resource.getFilename())
          .sorted()
          .collect(Collectors.toList());
    } catch (IOException e) {
      throw new RuntimeException("Failed to list GraphQL interface schema files", e);
    }
  }

  /**
   * Object types that the interface schema files extend with {@code implements <interfaceName>}.
   * graphql-java does not inherit data fetchers from an interface, so each implementer is wired.
   *
   * <p>Only {@code extend type ... implements} in {@code interfaces/*.graphql} is seen, not {@code
   * type X implements} in other schema files or plugin schemas. EntityIncidentsWiringTest checks
   * the built schema for any type this misses.
   */
  public static List<String> typesImplementing(@Nonnull final String interfaceName) {
    final SchemaParser parser = new SchemaParser();
    return interfaceSchemaFiles().stream()
        .flatMap(
            schemaFile ->
                parser.parse(fileBasedSchema(schemaFile)).objectTypeExtensions().values().stream())
        .flatMap(List::stream)
        .filter(
            extension ->
                extension.getImplements().stream()
                    .anyMatch(
                        type ->
                            type instanceof TypeName typeName
                                && typeName.getName().equals(interfaceName)))
        .map(ObjectTypeExtensionDefinition::getName)
        .distinct()
        .sorted()
        .collect(Collectors.toList());
  }

  public static String fileBasedSchema(String fileName) {
    String schema;
    try {
      InputStream is = Thread.currentThread().getContextClassLoader().getResourceAsStream(fileName);
      schema = IOUtils.toString(is, StandardCharsets.UTF_8);
      is.close();
    } catch (IOException e) {
      throw new RuntimeException("Failed to find GraphQL Schema with name " + fileName, e);
    }
    return schema;
  }

  private void configureAnalyticsResolvers(final RuntimeWiring.Builder builder) {
    final boolean isAnalyticsEnabled = analyticsService != null;
    builder
        .type(
            "Query",
            typeWiring ->
                typeWiring.dataFetcher(
                    "isAnalyticsEnabled", new IsAnalyticsEnabledResolver(isAnalyticsEnabled)))
        .type(
            "AnalyticsChart",
            typeWiring -> typeWiring.typeResolver(new AnalyticsChartTypeResolver()));
    if (isAnalyticsEnabled) {
      builder.type(
          "Query",
          typeWiring ->
              typeWiring
                  .dataFetcher(
                      "getAnalyticsCharts", new GetChartsResolver(analyticsService, entityClient))
                  .dataFetcher("getHighlights", new GetHighlightsResolver(analyticsService))
                  .dataFetcher(
                      "getMetadataAnalyticsCharts",
                      new GetMetadataAnalyticsResolver(entityClient)));
    }
  }

  private void configureContainerResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Container",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration))
                .dataFetcher("entities", new ContainerEntitiesResolver(entityClient))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> ((Container) env.getSource()).getPlatform().getUrn()))
                .dataFetcher(
                    "container",
                    new LoadableTypeResolver<>(
                        containerType,
                        (env) -> {
                          final Container container = env.getSource();
                          return container.getContainer() != null
                              ? container.getContainer().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "parentContainers", new ParentContainersResolver(entityClient, featureFlags))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final Container container = env.getSource();
                          return container.getDataPlatformInstance() != null
                              ? container.getDataPlatformInstance().getUrn()
                              : null;
                        })));
  }

  private void configureDataPlatformInstanceResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "DataPlatformInstance",
        typeWiring ->
            typeWiring.dataFetcher(
                "platform",
                new LoadableTypeResolver<>(
                    dataPlatformType,
                    (env) -> ((DataPlatformInstance) env.getSource()).getPlatform().getUrn())));
  }

  private void configureQueryResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Query",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "appConfig",
                    new AppConfigResolver(
                        gitVersion,
                        analyticsService != null,
                        this.ingestionConfiguration,
                        this.authenticationConfiguration,
                        this.authorizationConfiguration,
                        this.supportsImpactAnalysis,
                        this.visualConfiguration,
                        this.telemetryConfiguration,
                        this.testsConfiguration,
                        this.datahubConfiguration,
                        this.viewsConfiguration,
                        this.searchBarConfiguration,
                        this.searchCardConfiguration,
                        this.searchFlagsConfiguration,
                        this.homePageConfiguration,
                        this.featureFlags,
                        this.chromeExtensionConfiguration,
                        this.settingsService,
                        this.objectStorageClient != null
                            && this.objectStorageClient.isConfigured()
                            && this.objectStorageClient.supportsPresignedUrls(),
                        this.semanticSearchConfiguration,
                        this.entityIndexV3Enabled,
                        this.searchTemplatesEnabled))
                .dataFetcher(
                    "latestProductUpdate",
                    new ProductUpdateResolver(
                        this.productUpdateService, this.featureFlags, this.entityService))
                .dataFetcher("me", new MeResolver(this.entityClient, featureFlags))
                .dataFetcher("siblingGroups", new SiblingGroupsResolver(this.siblingGraphService))
                .dataFetcher("search", new SearchResolver(this.entityClient))
                .dataFetcher(
                    "searchAcrossEntities",
                    new SearchAcrossEntitiesResolver(this.entityClient, this.viewService))
                .dataFetcher(
                    "scrollAcrossEntities",
                    new ScrollAcrossEntitiesResolver(this.entityClient, this.viewService))
                .dataFetcher(
                    "searchAcrossLineage",
                    new SearchAcrossLineageResolver(
                        this.entityClient, this.entityRegistry, this.viewService))
                .dataFetcher(
                    "scrollAcrossLineage", new ScrollAcrossLineageResolver(this.entityClient))
                .dataFetcher(
                    "searchAcrossLineageCounts",
                    new SearchAcrossLineageCountsResolver(this.entityClient))
                .dataFetcher(
                    "aggregateAcrossEntities",
                    new AggregateAcrossEntitiesResolver(
                        this.entityClient, this.viewService, this.formService))
                .dataFetcher("autoComplete", new AutoCompleteResolver(searchableTypes))
                .dataFetcher(
                    "autoCompleteForMultiple",
                    new AutoCompleteForMultipleResolver(
                        searchableTypes, this.viewService, this.entityClient))
                .dataFetcher("browse", new BrowseResolver(browsableTypes))
                .dataFetcher("browsePaths", new BrowsePathsResolver(browsableTypes))
                .dataFetcher("dataset", getResolver(datasetType))
                .dataFetcher("role", getResolver(roleType))
                .dataFetcher(
                    "versionedDataset",
                    getResolver(
                        versionedDatasetType,
                        (env) ->
                            new VersionedUrn()
                                .setUrn(UrnUtils.getUrn(env.getArgument(URN_FIELD_NAME)))
                                .setVersionStamp(env.getArgument(VERSION_STAMP_FIELD_NAME))))
                .dataFetcher("notebook", getResolver(notebookType))
                .dataFetcher("corpUser", getResolver(corpUserType))
                .dataFetcher("corpGroup", getResolver(corpGroupType))
                .dataFetcher("dashboard", getResolver(dashboardType))
                .dataFetcher("chart", getResolver(chartType))
                .dataFetcher("tag", getResolver(tagType))
                .dataFetcher("dataFlow", getResolver(dataFlowType))
                .dataFetcher("dataJob", getResolver(dataJobType))
                .dataFetcher("dataProcessInstance", getResolver(dataProcessInstanceType))
                .dataFetcher("glossaryTerm", getResolver(glossaryTermType))
                .dataFetcher("glossaryNode", getResolver(glossaryNodeType))
                .dataFetcher("domain", getResolver((domainType)))
                .dataFetcher("erModelRelationship", getResolver(erModelRelationshipType))
                .dataFetcher("dataPlatform", getResolver(dataPlatformType))
                .dataFetcher("dataPlatformInstance", getResolver(dataPlatformInstanceType))
                .dataFetcher("mlFeatureTable", getResolver(mlFeatureTableType))
                .dataFetcher("mlFeature", getResolver(mlFeatureType))
                .dataFetcher("mlPrimaryKey", getResolver(mlPrimaryKeyType))
                .dataFetcher("mlModel", getResolver(mlModelType))
                .dataFetcher("mlModelGroup", getResolver(mlModelGroupType))
                .dataFetcher("assertion", getResolver(assertionType))
                .dataFetcher("form", getResolver(formType))
                .dataFetcher("view", getResolver(dataHubViewType))
                .dataFetcher("structuredProperty", getResolver(structuredPropertyType))
                .dataFetcher("versionSet", getResolver(versionSetType))
                .dataFetcher(
                    "resolveVersion",
                    new VersionSnapshotResolvers.ResolveVersionResolver(
                        this.entityVersioningService, this.featureFlags, entityTypes))
                .dataFetcher(
                    "batchResolveVersions",
                    new VersionSnapshotResolvers.BatchResolveVersionsResolver(
                        this.entityVersioningService, this.featureFlags))
                .dataFetcher(
                    "listCurrentVersions",
                    new VersionSnapshotResolvers.ListCurrentVersionsResolver(
                        this.entityVersioningService, this.featureFlags))
                .dataFetcher("listPolicies", new ListPoliciesResolver(this.entityClient))
                .dataFetcher("getGrantedPrivileges", new GetGrantedPrivilegesResolver())
                .dataFetcher("listUsers", new ListUsersResolver(this.entityClient))
                .dataFetcher(
                    "listGroups",
                    new ListGroupsResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "searchUsers",
                    new SearchUsersResolver(this.entityClient, this.viewService, this.formService))
                .dataFetcher(
                    "listRecommendations",
                    new ListRecommendationsResolver(recommendationsService, viewService))
                .dataFetcher(
                    "getEntityCounts", new EntityCountsResolver(this.entityClient, viewService))
                .dataFetcher(
                    "getAccessToken",
                    new GetAccessTokenResolver(
                        statefulTokenService, resolveAccessTokenConfiguration()))
                .dataFetcher("listAccessTokens", new ListAccessTokensResolver(this.entityClient))
                .dataFetcher(
                    "getAccessTokenMetadata",
                    new GetAccessTokenMetadataResolver(statefulTokenService, this.entityClient))
                .dataFetcher("debugAccess", new DebugAccessResolver(this.entityClient, graphClient))
                .dataFetcher(
                    "listServiceAccounts", new ListServiceAccountsResolver(this.entityClient))
                .dataFetcher("getServiceAccount", new GetServiceAccountResolver(this.entityClient))
                .dataFetcher("container", getResolver(containerType))
                .dataFetcher(
                    "listDomains",
                    new ListDomainsResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "listSecrets",
                    new ListSecretsResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "getSecretValues",
                    new GetSecretValuesResolver(this.entityClient, this.secretService))
                .dataFetcher(
                    "listIngestionSources", new ListIngestionSourcesResolver(this.entityClient))
                .dataFetcher("ingestionSource", getResolver(ingestionSourceType))
                .dataFetcher(
                    "listExecutionRequests", new ListExecutionRequestsResolver(this.entityClient))
                .dataFetcher("executionRequest", getResolver(executionRequestType))
                .dataFetcher("getSchemaBlame", new GetSchemaBlameResolver(this.timelineService))
                .dataFetcher(
                    "getTimeline", new GetTimelineResolver(this.timelineService, this.entityClient))
                .dataFetcher(
                    "getSchemaVersionList", new GetSchemaVersionListResolver(this.timelineService))
                .dataFetcher("test", getResolver(testType))
                .dataFetcher("listTests", new ListTestsResolver(entityClient))
                .dataFetcher(
                    "getRootGlossaryTerms", new GetRootGlossaryTermsResolver(this.entityClient))
                .dataFetcher(
                    "getRootGlossaryNodes", new GetRootGlossaryNodesResolver(this.entityClient))
                .dataFetcher("metric", getResolver(metricType))
                .dataFetcher("semanticModel", getResolver(semanticModelType))
                .dataFetcher("getRootMetrics", new GetRootMetricsResolver(this.entityClient))
                .dataFetcher("getSemanticModels", new GetSemanticModelsResolver(this.entityClient))
                .dataFetcher(
                    "entityExists", new EntityExistsResolver(this.entityService, this.featureFlags))
                .dataFetcher(
                    "getRootDataProducts", new GetRootDataProductsResolver(this.entityClient))
                .dataFetcher("entity", getEntityResolver())
                .dataFetcher("entities", getEntitiesResolver())
                .dataFetcher("listRoles", new ListRolesResolver(this.entityClient))
                .dataFetcher("getInviteToken", new GetInviteTokenResolver(this.inviteTokenService))
                .dataFetcher(
                    "listPosts",
                    new ListPostsResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "batchGetStepStates", new BatchGetStepStatesResolver(this.entityClient))
                .dataFetcher(
                    "listMyViews",
                    new ListMyViewsResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "listGlobalViews",
                    new ListGlobalViewsResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "listSearchTemplates",
                    new ListSearchTemplatesResolver(this.entityClient, this.systemOperationContext))
                .dataFetcher(
                    "searchTemplate",
                    new GetSearchTemplateResolver(
                        this.searchTemplateService, this.systemOperationContext))
                .dataFetcher(
                    "globalViewsSettings", new GlobalViewsSettingsResolver(this.settingsService))
                .dataFetcher(
                    "listQueries",
                    new ListQueriesResolver(this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "getQuickFilters",
                    new GetQuickFiltersResolver(
                        this.entityClient,
                        this.viewService,
                        this.searchQuickFiltersConfiguration,
                        this.searchDefaultMaxAggValues))
                .dataFetcher("dataProduct", getResolver(dataProductType))
                .dataFetcher(
                    "bulkEntityDataProducts", new BulkEntityDataProductsResolver(this.entityClient))
                .dataFetcher("application", getResolver(applicationType))
                .dataFetcher(
                    "listDataProductAssets",
                    new ListDataProductAssetsResolver(this.entityClient, this.viewService))
                .dataFetcher(
                    "listOwnershipTypes",
                    new ListOwnershipTypesResolver(
                        this.entityClient, this.entityIndexConfiguration))
                .dataFetcher(
                    "browseV2",
                    new BrowseV2Resolver(this.entityClient, this.viewService, this.formService))
                .dataFetcher("businessAttribute", getResolver(businessAttributeType))
                .dataFetcher(
                    "listBusinessAttributes", new ListBusinessAttributesResolver(this.entityClient))
                .dataFetcher(
                    "docPropagationSettings",
                    new DocPropagationSettingsResolver(this.settingsService))
                .dataFetcher(
                    "globalHomePageSettings",
                    new GlobalHomePageSettingsResolver(this.settingsService))
                .dataFetcher("mcpSettings", new McpSettingsResolver(this.settingsService))
                .dataFetcher(
                    "getPresignedUploadUrl",
                    new GetPresignedUploadUrlResolver(
                        this.objectStorageClient,
                        this.datahubConfiguration.getObjectStorage(),
                        this.entityClient)));
  }

  private DataFetcher getEntitiesResolver() {
    return new BatchGetEntitiesResolver(
        entityTypes,
        (env) -> {
          final QueryContext context = env.getContext();
          final List<String> urns = env.getArgument(URNS_FIELD_NAME);
          final Boolean checkForExistence = env.getArgument(CHECK_EXISTENCE_FIELD_NAME);
          return resolveRequestedEntities(
              context, urns, checkForExistence, entityClient, restrictedService);
        });
  }

  /**
   * Builds the placeholder entities for the bulk {@code entities(urns:)} field. Extracted from the
   * resolver lambda so the per-urn mapping is a named, unit-testable unit.
   */
  private static List<Entity> resolveRequestedEntities(
      final QueryContext context,
      @Nonnull final List<String> urns,
      @Nullable final Boolean checkForExistence,
      @Nonnull final EntityClient entityClient,
      @Nonnull final RestrictedService restrictedService) {
    return urns.stream()
        .map(UrnUtils::getUrn)
        .filter(
            urn ->
                ResolverUtils.filterEntitiesForExistence(
                    context.getOperationContext(), urn, entityClient, checkForExistence))
        .map(
            urn -> {
              try {
                return UrnToEntityMapper.map(context, urn);
              } catch (Exception e) {
                throw new RuntimeException("Failed to get entity", e);
              }
            })
        .collect(Collectors.toList());
  }

  private DataFetcher getEntityResolver() {
    return new EntityTypeResolver(
        entityTypes,
        (env) -> {
          try {
            final QueryContext context = env.getContext();
            Urn urn = Urn.createFromString(env.getArgument(URN_FIELD_NAME));
            return UrnToEntityMapper.map(context, urn);
          } catch (Exception e) {
            throw new RuntimeException("Failed to get entity", e);
          }
        });
  }

  private static DataFetcher getResolver(LoadableType<?, String> loadableType) {
    return getResolver(loadableType, GmsGraphQLEngine::getUrnField);
  }

  private static <T, K> DataFetcher getResolver(
      LoadableType<T, K> loadableType, Function<DataFetchingEnvironment, K> keyProvider) {
    return new LoadableTypeResolver<>(loadableType, keyProvider);
  }

  private static String getUrnField(DataFetchingEnvironment env) {
    return env.getArgument(URN_FIELD_NAME);
  }

  /**
   * Custom environments: the CustomFabricType entity, its list and CRUD operations, and the
   * customFabricType field of entities whose env is a custom value.
   */
  private void configureCustomFabricTypeResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Query",
        typeWiring ->
            typeWiring
                .dataFetcher("customFabricType", getResolver(customFabricTypeType))
                .dataFetcher(
                    "listCustomFabricTypes", new ListCustomFabricTypesResolver(entityClient)));
    builder.type(
        "Mutation",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "createCustomFabricType", new CreateCustomFabricTypeResolver(entityClient))
                .dataFetcher(
                    "updateCustomFabricType", new UpdateCustomFabricTypeResolver(entityClient))
                .dataFetcher(
                    "deleteCustomFabricType", new DeleteCustomFabricTypeResolver(entityClient)));
    builder.type(
        "CustomFabricType",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags)));
    builder.type(
        "Dataset",
        typeWiring ->
            typeWiring.dataFetcher(
                "customFabricType",
                customFabricTypeResolver(
                    env ->
                        ((com.linkedin.datahub.graphql.generated.Dataset) env.getSource())
                            .getEnv())));
    builder.type(
        "VersionedDataset",
        typeWiring ->
            typeWiring.dataFetcher(
                "customFabricType",
                customFabricTypeResolver(
                    env ->
                        ((com.linkedin.datahub.graphql.generated.VersionedDataset) env.getSource())
                            .getEnv())));
    builder.type(
        "MLModel",
        typeWiring ->
            typeWiring.dataFetcher(
                "customFabricType",
                customFabricTypeResolver(
                    env ->
                        ((com.linkedin.datahub.graphql.generated.MLModel) env.getSource())
                            .getEnv())));
    builder.type(
        "MLModelGroup",
        typeWiring ->
            typeWiring.dataFetcher(
                "customFabricType",
                customFabricTypeResolver(
                    env ->
                        ((com.linkedin.datahub.graphql.generated.MLModelGroup) env.getSource())
                            .getEnv())));
  }

  /**
   * Loads the CustomFabricType of a custom env; null, with no I/O, for a built-in or absent env.
   */
  private LoadableTypeResolver<com.linkedin.datahub.graphql.generated.CustomFabricType, String>
      customFabricTypeResolver(
          java.util.function.Function<DataFetchingEnvironment, String> envOfSource) {
    return new LoadableTypeResolver<>(
        customFabricTypeType, env -> FabricTypeMapper.customFabricTypeUrn(envOfSource.apply(env)));
  }

  private void configureLifecycleResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Query",
        typeWiring ->
            typeWiring.dataFetcher(
                "listLifecycleStages", new ListLifecycleStagesResolver(this.entityClient)));
    builder.type(
        "Status",
        typeWiring ->
            typeWiring.dataFetcher(
                "lifecycleStage",
                new LoadableTypeResolver<>(
                    lifecycleStageGraphType,
                    env -> {
                      com.linkedin.datahub.graphql.generated.Status status = env.getSource();
                      com.linkedin.datahub.graphql.generated.LifecycleStageType skeleton =
                          status.getLifecycleStage();
                      return skeleton != null ? skeleton.getUrn() : null;
                    })));
    builder.type(
        "Mutation",
        typeWiring ->
            typeWiring.dataFetcher(
                "setLifecycleStage", new SetLifecycleStageResolver(this.entityService)));
  }

  private void configureMutationResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Mutation",
        typeWiring -> {
          typeWiring
              .dataFetcher("updateDataset", new MutableTypeResolver<>(datasetType))
              .dataFetcher("updateDatasets", new MutableTypeBatchResolver<>(datasetType))
              .dataFetcher(
                  "createTag", new CreateTagResolver(this.entityClient, this.entityService))
              .dataFetcher("updateTag", new MutableTypeResolver<>(tagType))
              .dataFetcher("setTagColor", new SetTagColorResolver(entityClient, entityService))
              .dataFetcher("deleteTag", new DeleteTagResolver(entityClient))
              .dataFetcher("updateChart", new MutableTypeResolver<>(chartType))
              .dataFetcher("updateDashboard", new MutableTypeResolver<>(dashboardType))
              .dataFetcher("updateNotebook", new MutableTypeResolver<>(notebookType))
              .dataFetcher("updateDataJob", new MutableTypeResolver<>(dataJobType))
              .dataFetcher("updateDataFlow", new MutableTypeResolver<>(dataFlowType))
              .dataFetcher("updateCorpUserProperties", new MutableTypeResolver<>(corpUserType))
              .dataFetcher("updateCorpGroupProperties", new MutableTypeResolver<>(corpGroupType))
              .dataFetcher(
                  "updateERModelRelationship",
                  new UpdateERModelRelationshipResolver(this.entityClient))
              .dataFetcher(
                  "createERModelRelationship",
                  new CreateERModelRelationshipResolver(
                      this.entityClient, this.erModelRelationshipService))
              .dataFetcher("addTag", new AddTagResolver(entityService))
              .dataFetcher("addTags", new AddTagsResolver(entityService))
              .dataFetcher("batchAddTags", new BatchAddTagsResolver(entityService))
              .dataFetcher("removeTag", new RemoveTagResolver(entityService))
              .dataFetcher("batchRemoveTags", new BatchRemoveTagsResolver(entityService))
              .dataFetcher("addTerm", new AddTermResolver(entityService))
              .dataFetcher("batchAddTerms", new BatchAddTermsResolver(entityService))
              .dataFetcher("addTerms", new AddTermsResolver(entityService))
              .dataFetcher("removeTerm", new RemoveTermResolver(entityService))
              .dataFetcher("batchRemoveTerms", new BatchRemoveTermsResolver(entityService))
              .dataFetcher("createPolicy", new UpsertPolicyResolver(this.entityClient))
              .dataFetcher("updatePolicy", new UpsertPolicyResolver(this.entityClient))
              .dataFetcher("deletePolicy", new DeletePolicyResolver(this.entityClient))
              .dataFetcher(
                  "updateDescription",
                  new UpdateDescriptionResolver(entityService, this.entityClient))
              .dataFetcher("addOwner", new AddOwnerResolver(entityService, entityClient))
              .dataFetcher("addOwners", new AddOwnersResolver(entityService, entityClient))
              .dataFetcher(
                  "batchAddOwners", new BatchAddOwnersResolver(entityService, entityClient))
              .dataFetcher("removeOwner", new RemoveOwnerResolver(entityService, entityClient))
              .dataFetcher(
                  "batchRemoveOwners", new BatchRemoveOwnersResolver(entityService, entityClient))
              .dataFetcher("addLink", new AddLinkResolver(entityService, this.entityClient))
              .dataFetcher(
                  "patchEntity",
                  new PatchEntityResolver(entityService, entityClient, entityRegistry))
              .dataFetcher(
                  "patchEntities",
                  new PatchEntitiesResolver(entityService, entityClient, entityRegistry))
              .dataFetcher("updateLink", new UpdateLinkResolver(entityService, this.entityClient))
              .dataFetcher("upsertLink", new UpsertLinkResolver(entityService, this.entityClient))
              .dataFetcher("removeLink", new RemoveLinkResolver(entityService, entityClient))
              .dataFetcher("addGroupMembers", new AddGroupMembersResolver(this.groupService))
              .dataFetcher("removeGroupMembers", new RemoveGroupMembersResolver(this.groupService))
              .dataFetcher("createGroup", new CreateGroupResolver(this.groupService))
              .dataFetcher("removeUser", new RemoveUserResolver(this.entityClient))
              .dataFetcher(
                  "removeGroup", new RemoveGroupResolver(this.entityClient, this.groupService))
              .dataFetcher("updateUserStatus", new UpdateUserStatusResolver(this.entityClient))
              .dataFetcher(
                  "createDomain", new CreateDomainResolver(this.entityClient, this.entityService))
              .dataFetcher("createLogicalModel", new CreateLogicalModelResolver(this.entityClient))
              .dataFetcher("linkPhysicalChild", new LinkPhysicalChildResolver(this.entityClient))
              .dataFetcher(
                  "unlinkPhysicalChild", new UnlinkPhysicalChildResolver(this.entityClient))
              .dataFetcher(
                  "updateLogicalModelSchema",
                  new UpdateLogicalModelSchemaResolver(this.entityClient, this.graphClient))
              .dataFetcher(
                  "moveDomain", new MoveDomainResolver(this.entityService, this.entityClient))
              .dataFetcher(
                  "moveDataProduct",
                  new MoveDataProductResolver(
                      this.entityService, this.entityClient, this.dataProductService))
              .dataFetcher("deleteDomain", new DeleteDomainResolver(entityClient))
              .dataFetcher(
                  "setDomain", new SetDomainResolver(this.entityClient, this.entityService))
              .dataFetcher(
                  "batchSetDomain", new BatchSetDomainResolver(this.entityService, entityClient))
              .dataFetcher(
                  "updateDeprecation",
                  new UpdateDeprecationResolver(this.entityClient, this.entityService))
              .dataFetcher(
                  "batchUpdateDeprecation", new BatchUpdateDeprecationResolver(entityService))
              .dataFetcher(
                  "unsetDomain", new UnsetDomainResolver(this.entityClient, this.entityService))
              .dataFetcher(
                  "createSecret", new CreateSecretResolver(this.entityClient, this.secretService))
              .dataFetcher("deleteSecret", new DeleteSecretResolver(this.entityClient))
              .dataFetcher(
                  "updateSecret", new UpdateSecretResolver(this.entityClient, this.secretService))
              .dataFetcher(
                  "createAccessToken",
                  new CreateAccessTokenResolver(
                      this.statefulTokenService,
                      this.entityClient,
                      resolveAccessTokenConfiguration()))
              .dataFetcher(
                  "revokeAccessToken",
                  new RevokeAccessTokenResolver(this.entityClient, this.statefulTokenService))
              .dataFetcher(
                  "createServiceAccount", new CreateServiceAccountResolver(this.entityClient))
              .dataFetcher(
                  "deleteServiceAccount", new DeleteServiceAccountResolver(this.entityClient))
              .dataFetcher(
                  "updateServiceAccountDefaultView",
                  new UpdateServiceAccountDefaultViewResolver(
                      this.settingsService, this.entityClient, this.viewService))
              .dataFetcher(
                  "createIngestionSource", new UpsertIngestionSourceResolver(this.entityClient))
              .dataFetcher(
                  "updateIngestionSource", new UpsertIngestionSourceResolver(this.entityClient))
              .dataFetcher(
                  "deleteIngestionSource", new DeleteIngestionSourceResolver(this.entityClient))
              .dataFetcher(
                  "createIngestionExecutionRequest",
                  new CreateIngestionExecutionRequestResolver(
                      this.entityClient,
                      this.ingestionConfiguration,
                      this.ingestionCliVersionMatrixService))
              .dataFetcher(
                  "cancelIngestionExecutionRequest",
                  new CancelIngestionExecutionRequestResolver(this.entityClient))
              .dataFetcher(
                  "createTestConnectionRequest",
                  new CreateTestConnectionRequestResolver(
                      this.entityClient,
                      this.ingestionConfiguration,
                      this.ingestionCliVersionMatrixService))
              .dataFetcher(
                  "upsertCustomAssertion", new UpsertCustomAssertionResolver(assertionService))
              .dataFetcher(
                  "reportAssertionResult", new ReportAssertionResultResolver(assertionService))
              .dataFetcher(
                  "deleteAssertion",
                  new DeleteAssertionResolver(this.entityClient, this.entityService))
              .dataFetcher("createTest", new CreateTestResolver(this.entityClient))
              .dataFetcher("updateTest", new UpdateTestResolver(this.entityClient))
              .dataFetcher("deleteTest", new DeleteTestResolver(this.entityClient))
              .dataFetcher("reportOperation", new ReportOperationResolver(this.entityClient))
              .dataFetcher(
                  "createGlossaryTerm",
                  new CreateGlossaryTermResolver(this.entityClient, this.entityService))
              .dataFetcher(
                  "createGlossaryNode",
                  new CreateGlossaryNodeResolver(this.entityClient, this.entityService))
              .dataFetcher(
                  "updateParentNode",
                  new UpdateParentNodeResolver(this.entityService, this.entityClient))
              .dataFetcher(
                  "deleteGlossaryEntity",
                  new DeleteGlossaryEntityResolver(
                      this.entityClient, this.entityService, this.entityVersioningService))
              .dataFetcher(
                  "updateName", new UpdateNameResolver(this.entityService, this.entityClient))
              .dataFetcher(
                  "addRelatedTerms",
                  new AddRelatedTermsResolver(this.entityService, this.entityClient))
              .dataFetcher(
                  "removeRelatedTerms",
                  new RemoveRelatedTermsResolver(this.entityService, this.entityClient))
              .dataFetcher(
                  "createNativeUserResetToken",
                  new CreateNativeUserResetTokenResolver(this.nativeUserService))
              .dataFetcher(
                  "batchUpdateSoftDeleted", new BatchUpdateSoftDeletedResolver(this.entityService))
              .dataFetcher("updateUserSetting", new UpdateUserSettingResolver(this.entityService))
              .dataFetcher("rollbackIngestion", new RollbackIngestionResolver(this.entityClient))
              .dataFetcher(
                  "batchAssignRole",
                  new BatchAssignRoleResolver(this.roleService, this.systemEntityClient))
              .dataFetcher(
                  "createInviteToken", new CreateInviteTokenResolver(this.inviteTokenService))
              .dataFetcher(
                  "acceptRole",
                  new AcceptRoleResolver(
                      this.roleService,
                      this.inviteTokenService,
                      this.entityService,
                      this.systemEntityClient,
                      this.systemOperationContext))
              .dataFetcher("createPost", new CreatePostResolver(this.postService))
              .dataFetcher("deletePost", new DeletePostResolver(this.postService))
              .dataFetcher("updatePost", new UpdatePostResolver(this.postService))
              .dataFetcher(
                  "batchUpdateStepStates", new BatchUpdateStepStatesResolver(this.entityClient))
              .dataFetcher("createView", new CreateViewResolver(this.viewService))
              .dataFetcher("updateView", new UpdateViewResolver(this.viewService))
              .dataFetcher("deleteView", new DeleteViewResolver(this.viewService))
              .dataFetcher(
                  "createSearchTemplate",
                  new CreateSearchTemplateResolver(this.searchTemplateService))
              .dataFetcher(
                  "updateSearchTemplate",
                  new UpdateSearchTemplateResolver(
                      this.searchTemplateService, this.systemOperationContext))
              .dataFetcher(
                  "deleteSearchTemplate",
                  new DeleteSearchTemplateResolver(
                      this.searchTemplateService, this.systemOperationContext))
              .dataFetcher(
                  "updateGlobalViewsSettings",
                  new UpdateGlobalViewsSettingsResolver(this.settingsService))
              .dataFetcher(
                  "updateCorpUserViewsSettings",
                  new UpdateCorpUserViewsSettingsResolver(this.settingsService))
              .dataFetcher(
                  "updateUserHomePageSettings",
                  new UpdateUserHomePageSettingsResolver(this.settingsService))
              .dataFetcher(
                  "updateCorpUserLocaleSettings",
                  new UpdateCorpUserLocaleSettingsResolver(this.settingsService))
              .dataFetcher(
                  "updateLineage",
                  new UpdateLineageResolver(this.entityService, this.lineageService))
              .dataFetcher("updateEmbed", new UpdateEmbedResolver(this.entityService))
              .dataFetcher("createQuery", new CreateQueryResolver(this.queryService))
              .dataFetcher("updateQuery", new UpdateQueryResolver(this.queryService))
              .dataFetcher("deleteQuery", new DeleteQueryResolver(this.queryService))
              .dataFetcher(
                  "createDataProduct",
                  new CreateDataProductResolver(this.dataProductService, this.entityService))
              .dataFetcher(
                  "updateDataProduct",
                  new UpdateDataProductResolver(this.dataProductService, this.entityClient))
              .dataFetcher(
                  "deleteDataProduct", new DeleteDataProductResolver(this.dataProductService))
              .dataFetcher(
                  "batchSetDataProduct", new BatchSetDataProductResolver(this.dataProductService))
              .dataFetcher(
                  "batchAddToDataProducts",
                  new BatchAddToDataProductsResolver(this.dataProductService, this.featureFlags))
              .dataFetcher(
                  "batchRemoveFromDataProducts",
                  new BatchRemoveFromDataProductsResolver(
                      this.dataProductService, this.featureFlags))
              .dataFetcher(
                  "createApplication",
                  new CreateApplicationResolver(this.applicationService, this.entityService))
              .dataFetcher(
                  "deleteApplication", new DeleteApplicationResolver(this.applicationService))
              .dataFetcher(
                  "batchSetApplication", new BatchSetApplicationResolver(this.applicationService))
              .dataFetcher(
                  "batchUnsetApplication",
                  new BatchUnsetApplicationResolver(this.applicationService))
              .dataFetcher(
                  "createOwnershipType", new CreateOwnershipTypeResolver(this.ownershipTypeService))
              .dataFetcher(
                  "updateOwnershipType", new UpdateOwnershipTypeResolver(this.ownershipTypeService))
              .dataFetcher(
                  "updateDisplayProperties",
                  new UpdateDisplayPropertiesResolver(this.entityService, this.entityClient))
              .dataFetcher(
                  "deleteOwnershipType", new DeleteOwnershipTypeResolver(this.ownershipTypeService))
              .dataFetcher("submitFormPrompt", new SubmitFormPromptResolver(this.formService))
              .dataFetcher("batchAssignForm", new BatchAssignFormResolver(this.formService))
              .dataFetcher(
                  "createDynamicFormAssignment",
                  new CreateDynamicFormAssignmentResolver(this.formService))
              .dataFetcher("verifyForm", new VerifyFormResolver(this.formService))
              .dataFetcher("batchRemoveForm", new BatchRemoveFormResolver(this.formService))
              .dataFetcher(
                  "upsertStructuredProperties",
                  new UpsertStructuredPropertiesResolver(this.entityClient))
              .dataFetcher(
                  "removeStructuredProperties",
                  new RemoveStructuredPropertiesResolver(this.entityClient))
              .dataFetcher(
                  "createStructuredProperty",
                  new CreateStructuredPropertyResolver(this.entityClient))
              .dataFetcher(
                  "updateStructuredProperty",
                  new UpdateStructuredPropertyResolver(this.entityClient))
              .dataFetcher(
                  "deleteStructuredProperty",
                  new DeleteStructuredPropertyResolver(this.entityClient))
              .dataFetcher("raiseIncident", new RaiseIncidentResolver(this.entityClient))
              .dataFetcher(
                  "updateIncidentStatus",
                  new UpdateIncidentStatusResolver(this.entityClient, this.entityService))
              .dataFetcher(
                  "updateIncident",
                  new UpdateIncidentResolver(this.incidentService, this.entityService))
              .dataFetcher(
                  "upsertIncident",
                  new UpsertIncidentResolver(this.incidentService, this.entityService))
              .dataFetcher(
                  "createForm", new CreateFormResolver(this.entityClient, this.formService))
              .dataFetcher("deleteForm", new DeleteFormResolver(this.entityClient))
              .dataFetcher("updateForm", new UpdateFormResolver(this.entityClient))
              .dataFetcher(
                  "upsertPageTemplate", new UpsertPageTemplateResolver(this.pageTemplateService))
              .dataFetcher(
                  "deletePageTemplate", new DeletePageTemplateResolver(this.pageTemplateService))
              .dataFetcher("upsertPageModule", new UpsertPageModuleResolver(this.pageModuleService))
              .dataFetcher("deletePageModule", new DeletePageModuleResolver(this.pageModuleService))
              .dataFetcher(
                  "createDataHubFile",
                  new CreateDataHubFileResolver(
                      this.dataHubFileService,
                      this.objectStorageClient,
                      this.datahubConfiguration.getObjectStorage()))
              .dataFetcher("setLogicalParent", new SetLogicalParentResolver(this.entityClient))
              .dataFetcher(
                  "updateDocPropagationSettings",
                  new UpdateDocPropagationSettingsResolver(this.settingsService))
              .dataFetcher(
                  "updateMcpSettings",
                  new UpdateMcpSettingsResolver(this.settingsService, this.featureFlags))
              .dataFetcher(
                  "updateApplicationsSettings",
                  new UpdateApplicationsSettingsResolver(this.settingsService))
              .dataFetcher(
                  "updateAssetSettings", new UpdateAssetSettingsResolver(this.entityClient));

          if (featureFlags.isBusinessAttributeEntityEnabled()) {
            typeWiring
                .dataFetcher(
                    "createBusinessAttribute",
                    new CreateBusinessAttributeResolver(
                        this.entityClient, this.entityService, this.businessAttributeService))
                .dataFetcher(
                    "updateBusinessAttribute",
                    new UpdateBusinessAttributeResolver(
                        this.entityClient, this.businessAttributeService))
                .dataFetcher(
                    "deleteBusinessAttribute",
                    new DeleteBusinessAttributeResolver(this.entityClient))
                .dataFetcher(
                    "addBusinessAttribute", new AddBusinessAttributeResolver(this.entityService))
                .dataFetcher(
                    "removeBusinessAttribute",
                    new RemoveBusinessAttributeResolver(this.entityService));
          }
          // Wired whatever the flags: the resolver reports FEATURE_DISABLED itself.
          typeWiring.dataFetcher(
              "createVersionSnapshot",
              new VersionSnapshotResolvers.CreateVersionSnapshotResolver(
                  this.entityVersioningService, this.featureFlags));
          if (featureFlags.isEntityVersioning()) {
            typeWiring
                .dataFetcher(
                    "linkAssetVersion",
                    new LinkAssetVersionResolver(this.entityVersioningService, this.featureFlags))
                .dataFetcher(
                    "unlinkAssetVersion",
                    new UnlinkAssetVersionResolver(this.entityVersioningService, this.featureFlags))
                .dataFetcher(
                    "createGlossaryTermVersion",
                    new CreateGlossaryTermVersionResolver(
                        this.entityClient,
                        this.entityService,
                        this.entityVersioningService,
                        this.featureFlags));
          }
          return typeWiring;
        });
  }

  private void configureGenericEntityResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "EntityEdge",
            typeWiring ->
                typeWiring.dataFetcher(
                    "destination",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((EntityEdge) env.getSource()).getDestination())))
        .type(
            "SearchResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((SearchResult) env.getSource()).getEntity())))
        .type(
            "SiblingMember",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((SiblingMember) env.getSource()).getEntity())))
        .type(
            "MatchedField",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((MatchedField) env.getSource()).getEntity())))
        .type(
            "SearchAcrossLineageResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((SearchAcrossLineageResult) env.getSource()).getEntity())))
        .type(
            "AggregationMetadata",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((AggregationMetadata) env.getSource()).getEntity())))
        .type(
            "RecommendationContent",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((RecommendationContent) env.getSource()).getEntity())))
        .type(
            "BrowseResults",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entities",
                    new EntityTypeBatchResolver(
                        entityTypes, (env) -> ((BrowseResults) env.getSource()).getEntities())))
        .type(
            "ParentDomainsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "domains",
                    new EntityTypeBatchResolver(
                        entityTypes,
                        (env) -> {
                          final ParentDomainsResult result = env.getSource();
                          return result != null ? result.getDomains() : null;
                        })))
        .type(
            "EntityRelationshipLegacy",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((EntityRelationshipLegacy) env.getSource()).getEntity())))
        .type(
            "EntityRelationship",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((EntityRelationship) env.getSource()).getEntity())))
        .type(
            "BrowseResultGroupV2",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((BrowseResultGroupV2) env.getSource()).getEntity())))
        .type(
            "BrowsePathEntry",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((BrowsePathEntry) env.getSource()).getEntity())))
        .type(
            "FacetMetadata",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> {
                          FacetMetadata facetMetadata = env.getSource();
                          return facetMetadata.getEntity() != null
                              ? facetMetadata.getEntity()
                              : null;
                        })))
        .type(
            "LineageRelationship",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "entity",
                        new EntityTypeResolver(
                            entityTypes,
                            (env) -> ((LineageRelationship) env.getSource()).getEntity()))
                    .dataFetcher(
                        "createdActor",
                        new EntityTypeResolver(
                            entityTypes,
                            (env) -> {
                              final LineageRelationship relationship = env.getSource();
                              return relationship.getCreatedActor() != null
                                  ? relationship.getCreatedActor()
                                  : null;
                            }))
                    .dataFetcher(
                        "updatedActor",
                        new EntityTypeResolver(
                            entityTypes,
                            (env) -> {
                              final LineageRelationship relationship = env.getSource();
                              return relationship.getUpdatedActor() != null
                                  ? relationship.getUpdatedActor()
                                  : null;
                            })))
        .type(
            "EntityDataProductAssociation",
            typeWiring ->
                typeWiring.dataFetcher(
                    "dataProduct",
                    new LoadableTypeResolver<>(
                        dataProductType,
                        (env) ->
                            ((EntityDataProductAssociation) env.getSource())
                                .getDataProduct()
                                .getUrn())))
        .type(
            "ListDomainsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "domains",
                    new LoadableTypeBatchResolver<>(
                        domainType,
                        (env) ->
                            ((ListDomainsResult) env.getSource())
                                .getDomains().stream()
                                    .map(Domain::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "GetRootGlossaryTermsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "terms",
                    new LoadableTypeBatchResolver<>(
                        glossaryTermType,
                        (env) ->
                            ((GetRootGlossaryTermsResult) env.getSource())
                                .getTerms().stream()
                                    .map(GlossaryTerm::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "GetRootGlossaryNodesResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "nodes",
                    new LoadableTypeBatchResolver<>(
                        glossaryNodeType,
                        (env) ->
                            ((GetRootGlossaryNodesResult) env.getSource())
                                .getNodes().stream()
                                    .map(GlossaryNode::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "GetRootMetricsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "metrics",
                    new LoadableTypeBatchResolver<>(
                        metricType,
                        (env) ->
                            ((GetRootMetricsResult) env.getSource())
                                .getMetrics().stream()
                                    .map(Metric::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "GetRootDataProductsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "dataProducts",
                    new LoadableTypeBatchResolver<>(
                        dataProductType,
                        (env) ->
                            ((GetRootDataProductsResult) env.getSource())
                                .getDataProducts().stream()
                                    .map(DataProduct::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "GetSemanticModelsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "semanticModels",
                    new LoadableTypeBatchResolver<>(
                        semanticModelType,
                        (env) ->
                            ((GetSemanticModelsResult) env.getSource())
                                .getSemanticModels().stream()
                                    .map(SemanticModel::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "AutoCompleteResults",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entities",
                    new EntityTypeBatchResolver(
                        entityTypes,
                        (env) -> ((AutoCompleteResults) env.getSource()).getEntities())))
        .type(
            "AutoCompleteResultForEntity",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entities",
                    new EntityTypeBatchResolver(
                        entityTypes,
                        (env) -> ((AutoCompleteResultForEntity) env.getSource()).getEntities())))
        .type(
            "PolicyMatchCriterionValue",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((PolicyMatchCriterionValue) env.getSource()).getEntity())))
        .type(
            "ListTestsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "tests",
                    new LoadableTypeBatchResolver<>(
                        testType,
                        (env) ->
                            ((ListTestsResult) env.getSource())
                                .getTests().stream()
                                    .map(Test::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "QuickFilter",
            typeWiring ->
                typeWiring.dataFetcher(
                    "entity",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((QuickFilter) env.getSource()).getEntity())))
        .type(
            "Owner",
            typeWiring ->
                typeWiring.dataFetcher(
                    "ownershipType",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((Owner) env.getSource()).getOwnershipType())))
        .type(
            "StructuredPropertiesEntry",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "structuredProperty",
                        new LoadableTypeResolver<>(
                            structuredPropertyType,
                            (env) ->
                                ((StructuredPropertiesEntry) env.getSource())
                                    .getStructuredProperty()
                                    .getUrn()))
                    .dataFetcher(
                        "valueEntities",
                        new BatchGetEntitiesResolver(
                            entityTypes,
                            (env) ->
                                ((StructuredPropertiesEntry) env.getSource()).getValueEntities())));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.Dataset} type.
   */
  private void configureDatasetResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "Dataset",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.datasetType))
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> ((Dataset) env.getSource()).getPlatform().getUrn()))
                    .dataFetcher(
                        "container",
                        new LoadableTypeResolver<>(
                            containerType,
                            (env) -> {
                              final Dataset dataset = env.getSource();
                              return dataset.getContainer() != null
                                  ? dataset.getContainer().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final Dataset dataset = env.getSource();
                              return dataset.getDataPlatformInstance() != null
                                  ? dataset.getDataPlatformInstance().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "datasetProfiles",
                        new TimeSeriesAspectResolver(
                            this.entityClient,
                            "dataset",
                            "datasetProfile",
                            DatasetProfileMapper::map,
                            null,
                            featureFlags.isTimeseriesAspectBatchLoadEnabled()))
                    .dataFetcher(
                        "operations",
                        new TimeSeriesAspectResolver(
                            this.entityClient,
                            "dataset",
                            "operation",
                            OperationMapper::map,
                            new SortCriterion()
                                .setField(OPERATION_EVENT_TIME_FIELD_NAME)
                                .setOrder(SortOrder.DESCENDING),
                            featureFlags.isTimeseriesAspectBatchLoadEnabled()))
                    .dataFetcher("usageStats", new DatasetUsageStatsResolver(this.usageClient))
                    .dataFetcher(
                        "operationsStats",
                        new DatasetOperationsStatsResolver(timeseriesAspectService))
                    .dataFetcher(
                        "timeseriesCapabilities", new TimeseriesCapabilitiesResolver(entityClient))
                    .dataFetcher(
                        "statsSummary",
                        new DatasetStatsSummaryResolver(this.usageClient, featureFlags))
                    .dataFetcher(
                        "health",
                        new EntityHealthResolver(
                            entityClient,
                            graphClient,
                            timeseriesAspectService,
                            new EntityHealthResolver.Config(
                                true, true, featureFlags.isShowTestsInHealthIcon()),
                            featureFlags))
                    .dataFetcher("schemaMetadata", new AspectResolver())
                    .dataFetcher(
                        "assertions", new EntityAssertionsResolver(entityClient, graphClient))
                    .dataFetcher("testResults", new TestResultsResolver(entityClient))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher("runs", new EntityRunsResolver(entityClient))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "parentContainers",
                        new ParentContainersResolver(entityClient, featureFlags))
                    .dataFetcher(
                        "siblingsSearch",
                        new SiblingsSearchResolver(
                            this.entityClient, this.viewService, this.featureFlags))
                    .dataFetcher(
                        "logicalParent",
                        new EntityTypeResolver(
                            entityTypes,
                            (env) ->
                                Optional.ofNullable((Dataset) env.getSource())
                                    .map(Dataset::getLogicalParent)
                                    .orElse(null))))
        .type(
            "Owner",
            typeWiring ->
                typeWiring.dataFetcher(
                    "owner",
                    new OwnerTypeResolver<>(
                        ownerTypes, (env) -> ((Owner) env.getSource()).getOwner())))
        .type(
            "Incident",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "entity",
                        new EntityTypeResolver(
                            entityTypes, (env) -> ((Incident) env.getSource()).getEntity()))
                    .dataFetcher(
                        "assignees",
                        new OwnerTypeBatchResolver(
                            ownerTypes, (env) -> ((Incident) env.getSource()).getAssignees())))
        .type(
            "SchemaField",
            typeWiring ->
                typeWiring.dataFetcher(
                    "schemaFieldEntity",
                    new LoadableTypeResolver<>(
                        schemaFieldType,
                        (env) -> ((SchemaField) env.getSource()).getSchemaFieldEntity().getUrn())))
        .type(
            "UserUsageCounts",
            typeWiring ->
                typeWiring.dataFetcher(
                    "user",
                    new LoadableTypeResolver<>(
                        corpUserType,
                        (env) -> ((UserUsageCounts) env.getSource()).getUser().getUrn())))
        .type(
            "ForeignKeyConstraint",
            typeWiring ->
                typeWiring.dataFetcher(
                    "foreignDataset",
                    new LoadableTypeResolver<>(
                        datasetType,
                        (env) ->
                            ((ForeignKeyConstraint) env.getSource()).getForeignDataset().getUrn())))
        .type(
            "Deprecation",
            typeWiring ->
                typeWiring.dataFetcher(
                    "replacement",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((Deprecation) env.getSource()).getReplacement())))
        .type(
            "SiblingProperties",
            typeWiring ->
                typeWiring.dataFetcher(
                    "siblings",
                    new EntityTypeBatchResolver(
                        new ArrayList<>(entityTypes),
                        (env) -> ((SiblingProperties) env.getSource()).getSiblings())))
        .type(
            "InstitutionalMemoryMetadata",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "author",
                        new LoadableTypeResolver<>(
                            corpUserType,
                            (env) ->
                                ((InstitutionalMemoryMetadata) env.getSource())
                                    .getAuthor()
                                    .getUrn()))
                    .dataFetcher(
                        "actor",
                        new EntityTypeResolver(
                            this.entityTypes,
                            (env) ->
                                (Entity)
                                    ((InstitutionalMemoryMetadata) env.getSource()).getActor())))
        .type(
            "DatasetStatsSummary",
            typeWiring ->
                typeWiring.dataFetcher(
                    "topUsersLast30Days",
                    new LoadableTypeBatchResolver<>(
                        corpUserType,
                        (env) -> {
                          DatasetStatsSummary summary = ((DatasetStatsSummary) env.getSource());
                          return summary.getTopUsersLast30Days() != null
                              ? summary.getTopUsersLast30Days().stream()
                                  .map(CorpUser::getUrn)
                                  .collect(Collectors.toList())
                              : null;
                        })));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.VersionedDataset} type.
   */
  private void configureVersionedDatasetResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "VersionedDataset",
        typeWiring -> typeWiring.dataFetcher("relationships", new StaticDataFetcher(null)));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.AccessTokenMetadata} type.
   */
  private void configureAccessAccessTokenMetadataResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "AccessToken",
        typeWiring ->
            typeWiring.dataFetcher(
                "metadata",
                new LoadableTypeResolver<>(
                    accessTokenMetadataType,
                    (env) -> ((AccessToken) env.getSource()).getMetadata().getUrn())));
    builder.type(
        "ListAccessTokenResult",
        typeWiring ->
            typeWiring.dataFetcher(
                "tokens",
                new LoadableTypeBatchResolver<>(
                    accessTokenMetadataType,
                    (env) ->
                        ((ListAccessTokenResult) env.getSource())
                            .getTokens().stream()
                                .map(AccessTokenMetadata::getUrn)
                                .collect(Collectors.toList()))));
    builder.type(
        "AccessTokenMetadata",
        typeWiring ->
            typeWiring.dataFetcher(
                "owner",
                new LoadableTypeResolver<>(
                    corpUserType,
                    (env) -> {
                      final AccessTokenMetadata token = env.getSource();
                      return token.getOwner() != null ? token.getOwner().getUrn() : null;
                    })));
  }

  private void configureGlossaryTermResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "GlossaryTerm",
        typeWiring ->
            typeWiring
                .dataFetcher("schemaMetadata", new AspectResolver())
                .dataFetcher("parentNodes", new ParentNodesResolver(entityClient, featureFlags))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
  }

  private void configureGlossaryNodeResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "GlossaryNode",
        typeWiring ->
            typeWiring
                .dataFetcher("parentNodes", new ParentNodesResolver(entityClient, featureFlags))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher("childrenCount", new GlossaryNodeChildrenCountResolver())
                .dataFetcher(
                    "glossaryChildrenSearch",
                    new GlossaryChildrenSearchResolver(this.entityClient, this.viewService))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
  }

  private void configureSchemaFieldResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "SchemaFieldEntity",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "parent",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((SchemaFieldEntity) env.getSource()).getParent()))
                .dataFetcher(
                    "logicalParent",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) ->
                            Optional.ofNullable((SchemaFieldEntity) env.getSource())
                                .map(SchemaFieldEntity::getLogicalParent)
                                .orElse(null)))
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient)));
  }

  private void configureEntityPathResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "EntityPath",
        typeWiring ->
            typeWiring.dataFetcher(
                "path",
                new BatchGetEntitiesResolver(
                    entityTypes, (env) -> ((EntityPath) env.getSource()).getPath())));
  }

  private void configureResolvedAuditStampResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "ResolvedAuditStamp",
        typeWiring ->
            typeWiring.dataFetcher(
                "actor",
                new LoadableTypeResolver<>(
                    corpUserType,
                    (env) -> {
                      ResolvedAuditStamp stamp = (ResolvedAuditStamp) env.getSource();
                      return stamp.getActor() != null ? stamp.getActor().getUrn() : null;
                    })));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.CorpUser} type.
   */
  private void configureCorpUserResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "CorpUser",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags)));
    builder.type(
        "CorpUserInfo",
        typeWiring ->
            typeWiring.dataFetcher(
                "manager",
                new LoadableTypeResolver<>(
                    corpUserType,
                    (env) -> {
                      final CorpUser manager = ((CorpUserInfo) env.getSource()).getManager();
                      return manager != null ? manager.getUrn() : null;
                    })));
    builder.type(
        "CorpUserHomePageSettings",
        typeWiring ->
            typeWiring.dataFetcher(
                "pageTemplate",
                new LoadableTypeResolver<>(
                    dataHubPageTemplateType,
                    (env) ->
                        ((CorpUserHomePageSettings) env.getSource()).getPageTemplate() != null
                            ? ((CorpUserHomePageSettings) env.getSource())
                                .getPageTemplate()
                                .getUrn()
                            : null)));
    builder.type(
        "CorpUserEditableProperties",
        typeWiring ->
            typeWiring.dataFetcher(
                "platforms",
                new LoadableTypeBatchResolver<>(
                    dataPlatformType,
                    (env) ->
                        ((CorpUserEditableProperties) env.getSource()).getPlatforms() != null
                            ? ((CorpUserEditableProperties) env.getSource())
                                .getPlatforms().stream()
                                    .map(DataPlatform::getUrn)
                                    .collect(Collectors.toList())
                            : ImmutableList.of())));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.ServiceAccount} type.
   */
  private void configureServiceAccountResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "ServiceAccount",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "defaultView",
                    new LoadableTypeResolver<>(
                        dataHubViewType,
                        (env) -> {
                          final ServiceAccount sa = env.getSource();
                          if (sa.getDefaultView() != null) {
                            return sa.getDefaultView().getUrn();
                          }
                          return null;
                        })));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.CorpGroup} type.
   */
  private void configureCorpGroupResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "CorpGroup",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags)));
    builder
        .type(
            "CorpGroupInfo",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "admins",
                        new LoadableTypeBatchResolver<>(
                            corpUserType,
                            (env) ->
                                ((CorpGroupInfo) env.getSource())
                                    .getAdmins().stream()
                                        .map(CorpUser::getUrn)
                                        .collect(Collectors.toList())))
                    .dataFetcher(
                        "members",
                        new LoadableTypeBatchResolver<>(
                            corpUserType,
                            (env) ->
                                ((CorpGroupInfo) env.getSource())
                                    .getMembers().stream()
                                        .map(CorpUser::getUrn)
                                        .collect(Collectors.toList()))))
        .type(
            "ListGroupsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "groups",
                    new LoadableTypeBatchResolver<>(
                        corpGroupType,
                        (env) ->
                            ((ListGroupsResult) env.getSource())
                                .getGroups().stream()
                                    .map(CorpGroup::getUrn)
                                    .collect(Collectors.toList()))));
  }

  private void configureTagAssociationResolver(final RuntimeWiring.Builder builder) {
    builder.type(
        "Tag",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver()));
    builder.type(
        "TagAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "tag",
                new LoadableTypeResolver<>(
                    tagType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.TagAssociation) env.getSource())
                            .getTag()
                            .getUrn())));
  }

  private void configureGlossaryTermAssociationResolver(final RuntimeWiring.Builder builder) {
    builder.type(
        "GlossaryTermAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "term",
                new LoadableTypeResolver<>(
                    glossaryTermType,
                    (env) -> ((GlossaryTermAssociation) env.getSource()).getTerm().getUrn())));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.Notebook} type.
   */
  private void configureNotebookResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Notebook",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.notebookType))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> ((Notebook) env.getSource()).getPlatform().getUrn()))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final Notebook notebook = env.getSource();
                          return notebook.getDataPlatformInstance() != null
                              ? notebook.getDataPlatformInstance().getUrn()
                              : null;
                        })));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.Dashboard} type.
   */
  private void configureDashboardResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Dashboard",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration))
                .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.dashboardType))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> ((Dashboard) env.getSource()).getPlatform().getUrn()))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final Dashboard dashboard = env.getSource();
                          return dashboard.getDataPlatformInstance() != null
                              ? dashboard.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "container",
                    new LoadableTypeResolver<>(
                        containerType,
                        (env) -> {
                          final Dashboard dashboard = env.getSource();
                          return dashboard.getContainer() != null
                              ? dashboard.getContainer().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "usageStats",
                    new DashboardUsageStatsResolver(
                        timeseriesAspectService,
                        featureFlags.isTimeseriesAspectBatchLoadEnabled(),
                        featureFlags.isTimeseriesAspectAggBatchLoadEnabled()))
                .dataFetcher(
                    "parentContainers", new ParentContainersResolver(entityClient, featureFlags))
                .dataFetcher(
                    "statsSummary",
                    new DashboardStatsSummaryResolver(timeseriesAspectService, featureFlags))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "health",
                    new EntityHealthResolver(
                        entityClient,
                        graphClient,
                        timeseriesAspectService,
                        new EntityHealthResolver.Config(false, true, false),
                        featureFlags)));
    builder.type(
        "DashboardInfo",
        typeWiring ->
            typeWiring.dataFetcher(
                "charts",
                new LoadableTypeBatchResolver<>(
                    chartType,
                    (env) ->
                        ((DashboardInfo) env.getSource())
                            .getCharts().stream()
                                .map(Chart::getUrn)
                                .collect(Collectors.toList()))));
    builder.type(
        "DashboardUserUsageCounts",
        typeWiring ->
            typeWiring.dataFetcher(
                "user",
                new LoadableTypeResolver<>(
                    corpUserType,
                    (env) -> ((DashboardUserUsageCounts) env.getSource()).getUser().getUrn())));
    builder.type(
        "DashboardStatsSummary",
        typeWiring ->
            typeWiring.dataFetcher(
                "topUsersLast30Days",
                new LoadableTypeBatchResolver<>(
                    corpUserType,
                    (env) -> {
                      DashboardStatsSummary summary = ((DashboardStatsSummary) env.getSource());
                      return summary.getTopUsersLast30Days() != null
                          ? summary.getTopUsersLast30Days().stream()
                              .map(CorpUser::getUrn)
                              .collect(Collectors.toList())
                          : null;
                    })));
  }

  private void configureStructuredPropertyResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "StructuredPropertyDefinition",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "valueType",
                    new LoadableTypeResolver<>(
                        dataTypeType,
                        (env) ->
                            ((StructuredPropertyDefinition) env.getSource())
                                .getValueType()
                                .getUrn()))
                .dataFetcher(
                    "entityTypes",
                    new LoadableTypeBatchResolver<>(
                        entityTypeType,
                        (env) ->
                            ((StructuredPropertyDefinition) env.getSource())
                                .getEntityTypes().stream()
                                    .map(entityTypeType.getKeyProvider())
                                    .collect(Collectors.toList())))
                .dataFetcher(
                    "allowedPlatforms",
                    new LoadableTypeBatchResolver<>(
                        dataPlatformType,
                        (env) -> {
                          final StructuredPropertyDefinition def =
                              (StructuredPropertyDefinition) env.getSource();
                          return def.getAllowedPlatforms() == null
                              ? Collections.emptyList()
                              : def.getAllowedPlatforms().stream()
                                  .map(dataPlatformType.getKeyProvider())
                                  .collect(Collectors.toList());
                        })));
    builder.type(
        "TypeQualifier",
        typeWiring ->
            typeWiring.dataFetcher(
                "allowedTypes",
                new LoadableTypeBatchResolver<>(
                    entityTypeType,
                    (env) ->
                        ((TypeQualifier) env.getSource())
                            .getAllowedTypes().stream()
                                .map(entityTypeType.getKeyProvider())
                                .collect(Collectors.toList()))));
    builder.type(
        "StructuredPropertyEntity",
        typeWiring ->
            typeWiring.dataFetcher(
                "exists", new EntityExistsResolver(entityService, featureFlags)));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.Chart} type.
   */
  private void configureChartResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Chart",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration))
                .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.chartType))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> ((Chart) env.getSource()).getPlatform().getUrn()))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final Chart chart = env.getSource();
                          return chart.getDataPlatformInstance() != null
                              ? chart.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "container",
                    new LoadableTypeResolver<>(
                        containerType,
                        (env) -> {
                          final Chart chart = env.getSource();
                          return chart.getContainer() != null
                              ? chart.getContainer().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "parentContainers", new ParentContainersResolver(entityClient, featureFlags))
                .dataFetcher(
                    "statsSummary", new ChartStatsSummaryResolver(this.timeseriesAspectService))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "health",
                    new EntityHealthResolver(
                        entityClient,
                        graphClient,
                        timeseriesAspectService,
                        new EntityHealthResolver.Config(false, true, false),
                        featureFlags)));
    builder.type(
        "ChartInfo",
        typeWiring ->
            typeWiring.dataFetcher(
                "inputs",
                new LoadableTypeBatchResolver<>(
                    datasetType,
                    (env) ->
                        ((ChartInfo) env.getSource())
                            .getInputs().stream()
                                .map(datasetType.getKeyProvider())
                                .collect(Collectors.toList()))));
  }

  /** Configures {@link graphql.schema.TypeResolver}s for any GQL 'union' or 'interface' types. */
  private void configureTypeResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "Entity",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        loadableTypes.stream()
                            .filter(graphType -> graphType instanceof EntityType)
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))))
        .type(
            "EntityWithRelationships",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        loadableTypes.stream()
                            .filter(graphType -> graphType instanceof EntityType)
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))))
        .type(
            "BrowsableEntity",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        browsableTypes.stream()
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))))
        .type(
            "HasLogicalParent",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        loadableTypes.stream()
                            .filter(graphType -> graphType instanceof EntityType)
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))))
        .type(
            "OwnerType",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        ownerTypes.stream()
                            .filter(graphType -> graphType instanceof EntityType)
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))))
        .type(
            "PlatformSchema",
            typeWiring -> typeWiring.typeResolver(new PlatformSchemaUnionTypeResolver()))
        .type(
            "HyperParameterValueType",
            typeWiring -> typeWiring.typeResolver(new HyperParameterValueTypeResolver()))
        .type("PropertyValue", typeWiring -> typeWiring.typeResolver(new PropertyValueResolver()))
        .type("ResolvedActor", typeWiring -> typeWiring.typeResolver(new ResolvedActorResolver()))
        .type("Aspect", typeWiring -> typeWiring.typeResolver(new AspectInterfaceTypeResolver()))
        .type(
            "TimeSeriesAspect",
            typeWiring -> typeWiring.typeResolver(new TimeSeriesAspectInterfaceTypeResolver()))
        .type("ResultsType", typeWiring -> typeWiring.typeResolver(new ResultsTypeResolver()))
        .type(
            "SupportsVersions",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        loadableTypes.stream()
                            .filter(graphType -> graphType instanceof EntityType)
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))))
        .type(
            "HasExecutionRuns",
            typeWiring ->
                typeWiring.typeResolver(
                    new EntityInterfaceTypeResolver(
                        loadableTypes.stream()
                            .filter(graphType -> graphType instanceof EntityType)
                            .map(graphType -> (EntityType<?, ?>) graphType)
                            .collect(Collectors.toList()))));

    final TypeResolver classNameTypeResolver = new ClassNameTypeResolver();
    for (String schemaFile : interfaceSchemaFiles()) {
      new SchemaParser()
          .parse(fileBasedSchema(schemaFile))
          .getTypes(InterfaceTypeDefinition.class)
          .forEach(
              iface ->
                  builder.type(
                      iface.getName(),
                      typeWiring -> typeWiring.typeResolver(classNameTypeResolver)));
    }
  }

  /** Configures custom type extensions leveraged within our GraphQL schema. */
  private void configureTypeExtensions(final RuntimeWiring.Builder builder) {
    builder.scalar(GraphQLLong);
  }

  /** Configures resolvers responsible for resolving the {@link ERModelRelationship} type. */
  private void configureERModelRelationshipResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "ERModelRelationship",
            typeWiring ->
                typeWiring
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags)))
        .type(
            "ERModelRelationshipProperties",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "source",
                        new LoadableTypeResolver<>(
                            datasetType,
                            (env) -> {
                              final ERModelRelationshipProperties erModelRelationshipProperties =
                                  env.getSource();
                              return erModelRelationshipProperties.getSource() != null
                                  ? erModelRelationshipProperties.getSource().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "destination",
                        new LoadableTypeResolver<>(
                            datasetType,
                            (env) -> {
                              final ERModelRelationshipProperties erModelRelationshipProperties =
                                  env.getSource();
                              return erModelRelationshipProperties.getDestination() != null
                                  ? erModelRelationshipProperties.getDestination().getUrn()
                                  : null;
                            })))
        .type(
            "Owner",
            typeWiring ->
                typeWiring.dataFetcher(
                    "owner",
                    new OwnerTypeResolver<>(
                        ownerTypes, (env) -> ((Owner) env.getSource()).getOwner())))
        .type(
            "InstitutionalMemoryMetadata",
            typeWiring ->
                typeWiring.dataFetcher(
                    "author",
                    new LoadableTypeResolver<>(
                        corpUserType,
                        (env) ->
                            ((InstitutionalMemoryMetadata) env.getSource()).getAuthor().getUrn())));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.DataJob} type.
   */
  private void configureDataJobResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "DataJob",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.dataJobType))
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher(
                        "dataFlow",
                        new LoadableTypeResolver<>(
                            dataFlowType,
                            (env) -> {
                              final DataJob dataJob = env.getSource();
                              return dataJob.getDataFlow() != null
                                  ? dataJob.getDataFlow().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final DataJob dataJob = env.getSource();
                              return dataJob.getDataPlatformInstance() != null
                                  ? dataJob.getDataPlatformInstance().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> {
                              final DataJob dataJob = env.getSource();
                              return dataJob != null && dataJob.getPlatform() != null
                                  ? dataJob.getPlatform().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "container",
                        new LoadableTypeResolver<>(
                            containerType,
                            (env) -> {
                              final DataJob dataJob = env.getSource();
                              return dataJob.getContainer() != null
                                  ? dataJob.getContainer().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "parentContainers",
                        new ParentContainersResolver(entityClient, featureFlags))
                    .dataFetcher("runs", new ExecutionRunsResolver(entityClient))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher(
                        "health",
                        new EntityHealthResolver(
                            entityClient,
                            graphClient,
                            timeseriesAspectService,
                            new EntityHealthResolver.Config(false, true, false),
                            featureFlags)))
        .type(
            "DataJobInputOutput",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "inputDatasets",
                        new LoadableTypeBatchResolver<>(
                            datasetType,
                            (env) ->
                                ((DataJobInputOutput) env.getSource())
                                    .getInputDatasets().stream()
                                        .map(datasetType.getKeyProvider())
                                        .collect(Collectors.toList())))
                    .dataFetcher(
                        "outputDatasets",
                        new LoadableTypeBatchResolver<>(
                            datasetType,
                            (env) ->
                                ((DataJobInputOutput) env.getSource())
                                    .getOutputDatasets().stream()
                                        .map(datasetType.getKeyProvider())
                                        .collect(Collectors.toList())))
                    .dataFetcher(
                        "inputDatajobs",
                        new LoadableTypeBatchResolver<>(
                            dataJobType,
                            (env) ->
                                ((DataJobInputOutput) env.getSource())
                                    .getInputDatajobs().stream()
                                        .map(DataJob::getUrn)
                                        .collect(Collectors.toList()))));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.DataFlow} type.
   */
  private void configureDataFlowResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "DataFlow",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration))
                .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.dataFlowType))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> ((DataFlow) env.getSource()).getPlatform().getUrn()))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final DataFlow dataFlow = env.getSource();
                          return dataFlow.getDataPlatformInstance() != null
                              ? dataFlow.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "container",
                    new LoadableTypeResolver<>(
                        containerType,
                        (env) -> {
                          final DataFlow dataFlow = env.getSource();
                          return dataFlow.getContainer() != null
                              ? dataFlow.getContainer().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "parentContainers", new ParentContainersResolver(entityClient, featureFlags))
                .dataFetcher("runs", new ExecutionRunsResolver(entityClient))
                .dataFetcher(
                    "health",
                    new EntityHealthResolver(
                        entityClient,
                        graphClient,
                        timeseriesAspectService,
                        new EntityHealthResolver.Config(false, true, false),
                        featureFlags)));
  }

  /**
   * Configures resolvers responsible for resolving the {@link
   * com.linkedin.datahub.graphql.generated.MLFeatureTable} type.
   */
  private void configureMLFeatureTableResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "MLFeatureTable",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher(
                        "browsePaths", new EntityBrowsePathsResolver(this.mlFeatureTableType))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> ((MLFeatureTable) env.getSource()).getPlatform().getUrn()))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final MLFeatureTable entity = env.getSource();
                              return entity.getDataPlatformInstance() != null
                                  ? entity.getDataPlatformInstance().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "health",
                        new EntityHealthResolver(
                            entityClient,
                            graphClient,
                            timeseriesAspectService,
                            new EntityHealthResolver.Config(false, true, false),
                            featureFlags)))
        .type(
            "MLFeatureTableProperties",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "mlFeatures",
                        new LoadableTypeBatchResolver<>(
                            mlFeatureType,
                            (env) ->
                                ((MLFeatureTableProperties) env.getSource()).getMlFeatures() != null
                                    ? ((MLFeatureTableProperties) env.getSource())
                                        .getMlFeatures().stream()
                                            .map(MLFeature::getUrn)
                                            .collect(Collectors.toList())
                                    : ImmutableList.of()))
                    .dataFetcher(
                        "mlPrimaryKeys",
                        new LoadableTypeBatchResolver<>(
                            mlPrimaryKeyType,
                            (env) ->
                                ((MLFeatureTableProperties) env.getSource()).getMlPrimaryKeys()
                                        != null
                                    ? ((MLFeatureTableProperties) env.getSource())
                                        .getMlPrimaryKeys().stream()
                                            .map(MLPrimaryKey::getUrn)
                                            .collect(Collectors.toList())
                                    : ImmutableList.of())))
        .type(
            "MLFeatureProperties",
            typeWiring ->
                typeWiring.dataFetcher(
                    "sources",
                    new LoadableTypeBatchResolver<>(
                        datasetType,
                        (env) -> {
                          if (((MLFeatureProperties) env.getSource()).getSources() == null) {
                            return Collections.emptyList();
                          }
                          return ((MLFeatureProperties) env.getSource())
                              .getSources().stream()
                                  .map(datasetType.getKeyProvider())
                                  .collect(Collectors.toList());
                        })))
        .type(
            "MLPrimaryKeyProperties",
            typeWiring ->
                typeWiring.dataFetcher(
                    "sources",
                    new LoadableTypeBatchResolver<>(
                        datasetType,
                        (env) -> {
                          if (((MLPrimaryKeyProperties) env.getSource()).getSources() == null) {
                            return Collections.emptyList();
                          }
                          return ((MLPrimaryKeyProperties) env.getSource())
                              .getSources().stream()
                                  .map(datasetType.getKeyProvider())
                                  .collect(Collectors.toList());
                        })))
        .type(
            "MLModel",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher("browsePaths", new EntityBrowsePathsResolver(this.mlModelType))
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> ((MLModel) env.getSource()).getPlatform().getUrn()))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final MLModel mlModel = env.getSource();
                              return mlModel.getDataPlatformInstance() != null
                                  ? mlModel.getDataPlatformInstance().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "health",
                        new EntityHealthResolver(
                            entityClient,
                            graphClient,
                            timeseriesAspectService,
                            new EntityHealthResolver.Config(false, true, false),
                            featureFlags)))
        .type(
            "MLModelProperties",
            typeWiring ->
                typeWiring.dataFetcher(
                    "groups",
                    new LoadableTypeBatchResolver<>(
                        mlModelGroupType,
                        (env) -> {
                          MLModelProperties properties = env.getSource();
                          if (properties.getGroups() != null) {
                            return properties.getGroups().stream()
                                .map(MLModelGroup::getUrn)
                                .collect(Collectors.toList());
                          }
                          return Collections.emptyList();
                        })))
        .type(
            "MLModelGroup",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher(
                        "browsePaths", new EntityBrowsePathsResolver(this.mlModelGroupType))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> ((MLModelGroup) env.getSource()).getPlatform().getUrn()))
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final MLModelGroup entity = env.getSource();
                              return entity.getDataPlatformInstance() != null
                                  ? entity.getDataPlatformInstance().getUrn()
                                  : null;
                            })))
        .type(
            "MLFeature",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final MLFeature entity = env.getSource();
                              return entity.getDataPlatformInstance() != null
                                  ? entity.getDataPlatformInstance().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "health",
                        new EntityHealthResolver(
                            entityClient,
                            graphClient,
                            timeseriesAspectService,
                            new EntityHealthResolver.Config(false, true, false),
                            featureFlags)))
        .type(
            "MLPrimaryKey",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "relatedDocuments",
                        new com.linkedin.datahub.graphql.resolvers.knowledge
                            .RelatedDocumentsResolver(
                            documentService, entityClient, entityIndexConfiguration))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                    .dataFetcher(
                        "lineage",
                        new EntityLineageResultResolver(
                            siblingGraphService,
                            restrictedService,
                            this.authorizationConfiguration,
                            this.featureFlags))
                    .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher(
                        "dataPlatformInstance",
                        new LoadableTypeResolver<>(
                            dataPlatformInstanceType,
                            (env) -> {
                              final MLPrimaryKey entity = env.getSource();
                              return entity.getDataPlatformInstance() != null
                                  ? entity.getDataPlatformInstance().getUrn()
                                  : null;
                            })));
  }

  private void configureGlossaryRelationshipResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "GlossaryTerm",
            typeWiring ->
                typeWiring.dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService)))
        .type(
            "GlossaryNode",
            typeWiring ->
                typeWiring.dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService)));
  }

  private void configureDomainResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Domain",
        typeWiring ->
            typeWiring
                .dataFetcher("entities", new DomainEntitiesResolver(this.entityClient, viewService))
                .dataFetcher("parentDomains", new ParentDomainsResolver())
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
    builder.type(
        "DomainAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "domain",
                new LoadableTypeResolver<>(
                    domainType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.DomainAssociation) env.getSource())
                            .getDomain()
                            .getUrn())));
  }

  private void configureDocumentResolvers(final RuntimeWiring.Builder builder) {
    // Delegate Knowledge Article wiring to consolidated resolver class
    new com.linkedin.datahub.graphql.resolvers.knowledge.DocumentResolvers(
            this.documentService,
            entityTypes,
            documentType,
            dataPlatformType,
            dataPlatformInstanceType,
            entityClient,
            this.entityService,
            this.graphClient,
            entityRegistry,
            this.timelineService,
            this.viewService,
            this.documentImportService,
            this.entityIndexConfiguration)
        .configureResolvers(builder);
  }

  private void configureFormResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "FormAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "form",
                new LoadableTypeResolver<>(
                    formType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.FormAssociation) env.getSource())
                            .getForm()
                            .getUrn())));
    builder.type(
        "StructuredPropertyParams",
        typeWiring ->
            typeWiring.dataFetcher(
                "structuredProperty",
                new LoadableTypeResolver<>(
                    structuredPropertyType,
                    (env) ->
                        ((StructuredPropertyParams) env.getSource())
                            .getStructuredProperty()
                            .getUrn())));
    builder.type(
        "FormActorAssignment",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "ownershipTypes",
                    new LoadableTypeBatchResolver<>(
                        ownershipType,
                        (env) -> {
                          final FormActorAssignment actors = env.getSource();
                          return actors.getOwnershipTypes() != null
                              ? actors.getOwnershipTypes().stream()
                                  .map(OwnershipTypeEntity::getUrn)
                                  .collect(Collectors.toList())
                              : null;
                        }))
                .dataFetcher(
                    "users",
                    new LoadableTypeBatchResolver<>(
                        corpUserType,
                        (env) -> {
                          final FormActorAssignment actors = env.getSource();
                          return actors.getUsers() != null
                              ? actors.getUsers().stream()
                                  .map(CorpUser::getUrn)
                                  .collect(Collectors.toList())
                              : null;
                        }))
                .dataFetcher(
                    "groups",
                    new LoadableTypeBatchResolver<>(
                        corpGroupType,
                        (env) -> {
                          final FormActorAssignment actors = env.getSource();
                          return actors.getGroups() != null
                              ? actors.getGroups().stream()
                                  .map(CorpGroup::getUrn)
                                  .collect(Collectors.toList())
                              : null;
                        }))
                .dataFetcher("isAssignedToMe", new IsFormAssignedToMeResolver()));
  }

  private void configureDataProductResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "DataProduct",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "entities",
                    new ListDataProductAssetsResolver(this.entityClient, this.viewService))
                .dataFetcher(
                    "parentDataProducts", new ParentDataProductsResolver(this.entityClient))
                .dataFetcher(
                    "childDataProducts", new DataProductChildrenResolver(entityClient, viewService))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
    builder.type(
        "DataProductProperties",
        typeWiring ->
            typeWiring.dataFetcher(
                "parentDataProduct",
                new LoadableTypeResolver<>(
                    dataProductType,
                    (env) -> {
                      final com.linkedin.datahub.graphql.generated.DataProductProperties props =
                          env.getSource();
                      return props.getParentDataProduct() != null
                          ? props.getParentDataProduct().getUrn()
                          : null;
                    })));
  }

  private void configureApplicationResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Application",
        typeWiring ->
            typeWiring
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                // Hydrate the parent application stub (ApplicationPartOf) so callers
                // get its properties, not just the urn.
                .dataFetcher(
                    "parentApplication",
                    new LoadableTypeResolver<>(
                        applicationType,
                        (env) -> {
                          final com.linkedin.datahub.graphql.generated.Application application =
                              env.getSource();
                          return application.getParentApplication() == null
                              ? null
                              : application.getParentApplication().getUrn();
                        }))
                .dataFetcher("parentApplications", new ParentApplicationsResolver())
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
    builder.type(
        "ParentApplicationsResult",
        typeWiring ->
            // Hydrate the stub Application objects (urn + type only, as built by
            // ParentApplicationsResolver) so callers get properties, not just the urn.
            typeWiring.dataFetcher(
                "applications",
                new LoadableTypeBatchResolver<>(
                    applicationType,
                    (env) -> {
                      final com.linkedin.datahub.graphql.generated.ParentApplicationsResult result =
                          env.getSource();
                      return result == null
                          ? java.util.Collections.emptyList()
                          : result.getApplications().stream()
                              .map(applicationType.getKeyProvider())
                              .collect(Collectors.toList());
                    })));
    builder.type(
        "ApplicationAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "application",
                new LoadableTypeResolver<>(
                    applicationType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.ApplicationAssociation)
                                env.getSource())
                            .getApplication()
                            .getUrn())));
  }

  private void configureApiResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Api",
        typeWiring ->
            typeWiring
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        this.dataPlatformType,
                        (env) -> {
                          final com.linkedin.datahub.graphql.generated.Api api = env.getSource();
                          return api.getPlatform() != null ? api.getPlatform().getUrn() : null;
                        }))
                // The mapper only sets the instance stub when the aspect has an instance; this
                // hydrates its non-null fields (instanceId) and resolves to null when absent.
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        this.dataPlatformInstanceType,
                        (env) -> {
                          final com.linkedin.datahub.graphql.generated.Api api = env.getSource();
                          return api.getDataPlatformInstance() != null
                              ? api.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags)));
    // Schema-by-reference on the signature: hydrate the input/output Dataset
    // stubs (Consumes / Produces edges) so the signature can show the datasets'
    // names, platforms and schemas. Empty list (not null) when absent — the
    // batch resolver NPEs on a null provider result.
    builder.type(
        "ApiSignature",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "inputDatasets",
                    omitMissingEntities(
                        new LoadableTypeBatchResolver<>(
                            datasetType,
                            (env) -> {
                              final ApiSignature signature = env.getSource();
                              return signature.getInputDatasets() == null
                                  ? new ArrayList<String>()
                                  : signature.getInputDatasets().stream()
                                      .map(datasetType.getKeyProvider())
                                      .collect(Collectors.toList());
                            })))
                .dataFetcher(
                    "outputDatasets",
                    omitMissingEntities(
                        new LoadableTypeBatchResolver<>(
                            datasetType,
                            (env) -> {
                              final ApiSignature signature = env.getSource();
                              return signature.getOutputDatasets() == null
                                  ? new ArrayList<String>()
                                  : signature.getOutputDatasets().stream()
                                      .map(datasetType.getKeyProvider())
                                      .collect(Collectors.toList());
                            }))));
  }

  private void configureRepositoryResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Query",
        typeWiring -> typeWiring.dataFetcher("repository", getResolver(this.repositoryType)));
    builder.type(
        "Repository",
        typeWiring ->
            typeWiring
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "relationships",
                    new EntityRelationshipsResultResolver(graphClient, entityService))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        this.dataPlatformType,
                        (env) -> {
                          final com.linkedin.datahub.graphql.generated.Repository repository =
                              env.getSource();
                          return repository.getPlatform() != null
                              ? repository.getPlatform().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "forkOf",
                    new LoadableTypeResolver<>(
                        this.repositoryType,
                        (env) -> {
                          final com.linkedin.datahub.graphql.generated.Repository repository =
                              env.getSource();
                          return repository.getForkOf() != null
                              ? repository.getForkOf().getUrn()
                              : null;
                        })));
  }

  /**
   * Drops batch-loaded entries that resolved to null (the referenced entity no longer exists) so a
   * dangling edge is omitted from a {@code [Entity!]} list instead of failing the whole field.
   */
  private static <T> DataFetcher<CompletableFuture<List<T>>> omitMissingEntities(
      final LoadableTypeBatchResolver<T, ?> resolver) {
    return env -> {
      final CompletableFuture<List<T>> loaded = resolver.get(env);
      return loaded == null
          ? null
          : loaded.thenApply(
              entities -> entities.stream().filter(Objects::nonNull).collect(Collectors.toList()));
    };
  }

  private void configureAssertionResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Assertion",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> ((Assertion) env.getSource()).getPlatform().getUrn()))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final Assertion assertion = env.getSource();
                          return assertion.getDataPlatformInstance() != null
                              ? assertion.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher("runEvents", new AssertionRunEventResolver(entityClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver())
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags)));
  }

  private void configureContractResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Dataset",
        typeWiring ->
            typeWiring.dataFetcher(
                "contract", new EntityDataContractResolver(this.entityClient, this.graphClient)));
    builder.type(
        "FreshnessContract",
        typeWiring ->
            typeWiring.dataFetcher(
                "assertion",
                new LoadableTypeResolver<>(
                    getAssertionType(),
                    (env) -> {
                      final FreshnessContract contract = env.getSource();
                      return contract.getAssertion() != null
                          ? contract.getAssertion().getUrn()
                          : null;
                    })));
    builder.type(
        "DataQualityContract",
        typeWiring ->
            typeWiring.dataFetcher(
                "assertion",
                new LoadableTypeResolver<>(
                    getAssertionType(),
                    (env) -> {
                      final DataQualityContract contract = env.getSource();
                      return contract.getAssertion() != null
                          ? contract.getAssertion().getUrn()
                          : null;
                    })));
    builder.type(
        "SchemaContract",
        typeWiring ->
            typeWiring.dataFetcher(
                "assertion",
                new LoadableTypeResolver<>(
                    getAssertionType(),
                    (env) -> {
                      final SchemaContract contract = env.getSource();
                      return contract.getAssertion() != null
                          ? contract.getAssertion().getUrn()
                          : null;
                    })));
    builder.type(
        "Mutation",
        typeWiring ->
            typeWiring.dataFetcher(
                "upsertDataContract",
                new UpsertDataContractResolver(this.entityClient, this.graphClient)));
  }

  private void configurePolicyResolvers(final RuntimeWiring.Builder builder) {
    // Register resolvers for "resolvedUsers" and "resolvedGroups" field of the
    // Policy type.
    builder.type(
        "ActorFilter",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "resolvedUsers",
                    new LoadableTypeBatchResolver<>(
                        corpUserType,
                        (env) -> {
                          final ActorFilter filter = env.getSource();
                          return filter.getUsers();
                        }))
                .dataFetcher(
                    "resolvedGroups",
                    new LoadableTypeBatchResolver<>(
                        corpGroupType,
                        (env) -> {
                          final ActorFilter filter = env.getSource();
                          return filter.getGroups();
                        }))
                .dataFetcher(
                    "resolvedRoles",
                    new LoadableTypeBatchResolver<>(
                        dataHubRoleType,
                        (env) -> {
                          final ActorFilter filter = env.getSource();
                          return filter.getRoles();
                        }))
                .dataFetcher(
                    "resolvedOwnershipTypes",
                    new LoadableTypeBatchResolver<>(
                        ownershipType,
                        (env) -> {
                          final ActorFilter filter = env.getSource();
                          return filter.getResourceOwnersTypes();
                        })));
  }

  private void configureDataHubRoleResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "DataHubRole",
        typeWiring ->
            typeWiring
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher("aspects", new WeaklyTypedAspectsResolver()));
  }

  private void configureViewResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "DataHubView",
            typeWiring ->
                typeWiring.dataFetcher(
                    "relationships", new EntityRelationshipsResultResolver(graphClient)))
        .type(
            "ListViewsResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "views",
                    OmitUnrepresentableEntities.from(
                        new LoadableTypeBatchResolver<>(
                            dataHubViewType,
                            (env) ->
                                ((ListViewsResult) env.getSource())
                                    .getViews().stream()
                                        .map(DataHubView::getUrn)
                                        .collect(Collectors.toList())))))
        .type(
            "CorpUserViewsSettings",
            typeWiring ->
                typeWiring.dataFetcher(
                    "defaultView",
                    new LoadableTypeResolver<>(
                        dataHubViewType,
                        (env) -> {
                          final CorpUserViewsSettings settings = env.getSource();
                          if (settings.getDefaultView() != null) {
                            return settings.getDefaultView().getUrn();
                          }
                          return null;
                        })));
  }

  private void configureQueryEntityResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "QueryEntity",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> {
                              final QueryEntity query = env.getSource();
                              return query.getPlatform() != null
                                  ? query.getPlatform().getUrn()
                                  : null;
                            }))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient)))
        .type(
            "QueryProperties",
            typeWiring ->
                typeWiring.dataFetcher(
                    "origin",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((QueryProperties) env.getSource()).getOrigin())))
        .type(
            "ListQueriesResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "queries",
                    new LoadableTypeBatchResolver<>(
                        queryType,
                        (env) ->
                            ((ListQueriesResult) env.getSource())
                                .getQueries().stream()
                                    .map(QueryEntity::getUrn)
                                    .collect(Collectors.toList()))))
        .type(
            "QuerySubject",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "dataset",
                        new LoadableTypeResolver<>(
                            datasetType,
                            (env) -> ((QuerySubject) env.getSource()).getDataset().getUrn()))
                    .dataFetcher(
                        "schemaField",
                        new LoadableTypeResolver<>(
                            schemaFieldType,
                            (env) ->
                                ((QuerySubject) env.getSource()).getSchemaField() != null
                                    ? ((QuerySubject) env.getSource()).getSchemaField().getUrn()
                                    : null)));
  }

  private void configureOwnershipTypeResolver(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "OwnershipTypeEntity",
            typeWiring ->
                typeWiring.dataFetcher(
                    "relationships", new EntityRelationshipsResultResolver(graphClient)))
        .type(
            "ListOwnershipTypesResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "ownershipTypes",
                    new LoadableTypeBatchResolver<>(
                        ownershipType,
                        (env) ->
                            ((ListOwnershipTypesResult) env.getSource())
                                .getOwnershipTypes().stream()
                                    .map(OwnershipTypeEntity::getUrn)
                                    .collect(Collectors.toList()))));
  }

  private void configureDataProcessInstanceResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "DataProcessInstance",
        typeWiring ->
            typeWiring
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        (env) -> {
                          final DataProcessInstance dataProcessInstance = env.getSource();
                          return dataProcessInstance != null
                                  && dataProcessInstance.getPlatform() != null
                              ? dataProcessInstance.getPlatform().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        (env) -> {
                          final DataProcessInstance dataProcessInstance = env.getSource();
                          return dataProcessInstance != null
                                  && dataProcessInstance.getDataPlatformInstance() != null
                              ? dataProcessInstance.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "parentContainers", new ParentContainersResolver(entityClient, featureFlags))
                .dataFetcher(
                    "container",
                    new LoadableTypeResolver<>(
                        containerType,
                        (env) -> {
                          final DataProcessInstance dpi = env.getSource();
                          return dpi.getContainer() != null ? dpi.getContainer().getUrn() : null;
                        }))
                .dataFetcher(
                    "parentTemplate",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((DataProcessInstance) env.getSource()).getParentTemplate()))
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher(
                    "state",
                    new TimeSeriesAspectResolver(
                        this.entityClient,
                        "dataProcessInstance",
                        DATA_PROCESS_INSTANCE_RUN_EVENT_ASPECT_NAME,
                        DataProcessInstanceRunEventMapper::map,
                        null,
                        featureFlags.isTimeseriesAspectBatchLoadEnabled())));
  }

  private void configureTestResultResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "TestResult",
        typeWiring ->
            typeWiring.dataFetcher(
                "test",
                new LoadableTypeResolver<>(
                    testType,
                    (env) -> {
                      final TestResult testResult = env.getSource();
                      return testResult.getTest() != null ? testResult.getTest().getUrn() : null;
                    })));
  }

  private static <T, K> DataLoader<K, DataFetcherResult<T>> createDataLoader(
      final LoadableType<T, K> graphType, final QueryContext queryContext) {
    BatchLoaderContextProvider contextProvider = () -> queryContext;
    // Include AspectLoadContext in the cache key so a later dispatch of the same URN with a
    // disjoint selection does not reuse an under-hydrated DataFetcherResult. Loads without an
    // AspectLoadContext key context keep key-only caching. Identical contexts still cache-hit.
    // Batching remains key-based; resolver-side QueryContext merge is still required when the
    // cache collapses duplicate (key + identical-context) loads before dispatch.
    CacheKey<K> aspectAwareCacheKey =
        new CacheKey<K>() {
          @Override
          public Object getKey(K key) {
            return key;
          }

          @Override
          public Object getKeyWithContext(K key, Object keyContext) {
            if (keyContext instanceof AspectLoadContext) {
              return List.of(key, ((AspectLoadContext) keyContext).cacheKeySignature());
            }
            return key;
          }
        };
    DataLoaderOptions loaderOptions =
        DataLoaderOptions.newOptions()
            .setBatchLoaderContextProvider(contextProvider)
            .setCacheKeyFunction(aspectAwareCacheKey);

    // Capture the OTel context at DataLoader creation time. LazyDataLoaderRegistry makes the OTel
    // operation context current before calling this method (via setOtelContext /
    // OtelContextCaptureInstrumentation), so batchContext holds the operation span. Restoring it
    // inside the supplier ensures getEntitiesV2 and other batch spans are children of the
    // operation rather than of whichever field resolver or ForkJoinPool thread dispatches the
    // batch.
    final Context batchContext = Context.current();

    return DataLoader.newDataLoader(
        (keys, context) ->
            GraphQLConcurrencyUtils.supplyAsync(
                () -> {
                  try (Scope ignored = batchContext.makeCurrent()) {
                    try {
                      log.debug(
                          "Batch loading entities of type: {}, keys: {}", graphType.name(), keys);
                      // Dispatch-side union: merge key contexts that reached this batch into the
                      // request-scoped accumulator. Resolver-side merge at enqueue remains
                      // necessary when DataLoader caching suppresses duplicate key contexts
                      // before dispatch (same key + same AspectLoadContext cache signature).
                      QueryContext qc = context.getContext();
                      AspectLoadContext fromKeys =
                          AspectUtils.unionKeyContexts(context.getKeyContextsList());
                      if (qc != null && fromKeys != null) {
                        qc.mergeAspectLoadContext(graphType.name(), fromKeys);
                      }
                      return graphType.batchLoad(keys, qc);
                    } catch (Exception e) {
                      log.error(
                          String.format(
                                  "Failed to load Entities of type: %s, keys: %s",
                                  graphType.name(), keys)
                              + " "
                              + e.getMessage());
                      throw new RuntimeException(
                          String.format("Failed to retrieve entities of type %s", graphType.name()),
                          e);
                    }
                  }
                },
                graphType.getClass().getSimpleName(),
                "batchLoad"),
        loaderOptions);
  }

  private void configureIngestionSourceResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "IngestionSource",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "executions",
                        new IngestionSourceExecutionRequestsResolver(this.entityClient))
                    .dataFetcher(
                        "platform",
                        new LoadableTypeResolver<>(
                            dataPlatformType,
                            (env) -> {
                              final IngestionSource ingestionSource = env.getSource();
                              return ingestionSource.getPlatform() != null
                                  ? ingestionSource.getPlatform().getUrn()
                                  : null;
                            }))
                    .dataFetcher(
                        "latestSuccessfulExecution",
                        new GetLatestSuccessfulExecutionRequestResolver(
                            this.entityClient, this.executionRequestType)))
        .type(
            "ListIngestionSourcesResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "ingestionSources",
                    OmitUnrepresentableEntities.from(
                        new LoadableTypeBatchResolver<>(
                            ingestionSourceType,
                            (env) -> {
                              final ListIngestionSourcesResult listIngestionSourcesResult =
                                  env.getSource();
                              return listIngestionSourcesResult.getIngestionSources().stream()
                                  .map(IngestionSource::getUrn)
                                  .collect(Collectors.toList());
                            }))));
  }

  private void configureExecutionRequestResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "ExecutionRequest",
            typeWiring ->
                typeWiring.dataFetcher(
                    "source",
                    new LoadableTypeResolver<>(
                        ingestionSourceType,
                        (env) -> {
                          final ExecutionRequest executionRequest = env.getSource();

                          if (executionRequest.getInput() == null) {
                            return null;
                          }
                          if (executionRequest.getInput().getSource() == null) {
                            return null;
                          }
                          return executionRequest.getInput().getSource().getIngestionSource();
                        })))
        .type(
            "IngestionSourceExecutionRequests",
            typeWiring ->
                typeWiring.dataFetcher(
                    "executionRequests",
                    new LoadableTypeBatchResolver<>(
                        executionRequestType,
                        (env) -> {
                          final IngestionSourceExecutionRequests executionRequests =
                              env.getSource();
                          return executionRequests.getExecutionRequests().stream()
                              .map(ExecutionRequest::getUrn)
                              .collect(Collectors.toList());
                        })));
  }

  private void configureExecutionRequestInputResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "ExecutionRequestInput",
        typeWiring ->
            typeWiring.dataFetcher(
                "actor",
                new LoadableTypeResolver<>(
                    corpUserType,
                    (env) -> {
                      final ExecutionRequestInput executionRequestInput = env.getSource();
                      return executionRequestInput.getActorUrn();
                    })));
  }

  private void configureIncidentResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Incident",
        typeWiring ->
            typeWiring.dataFetcher(
                "relationships", new EntityRelationshipsResultResolver(graphClient)));
    builder.type(
        "IncidentSource",
        typeWiring ->
            typeWiring.dataFetcher(
                "source",
                new LoadableTypeResolver<>(
                    this.assertionType,
                    (env) -> {
                      final IncidentSource incidentSource = env.getSource();
                      return incidentSource.getSource() != null
                          ? incidentSource.getSource().getUrn()
                          : null;
                    })));

    final List<String> incidentEntityTypes = typesImplementing(HAS_INCIDENTS_INTERFACE);
    if (incidentEntityTypes.isEmpty()) {
      // An empty classpath scan leaves every incidents field null. Log it rather than fail
      // startup, so the rest of GMS (including ingestion) keeps running.
      log.error(
          "No GraphQL types implement {} in the interface schemas; incidents fields will resolve"
              + " to null",
          HAS_INCIDENTS_INTERFACE);
    }
    for (String entity : incidentEntityTypes) {
      builder.type(
          entity,
          typeWiring ->
              typeWiring.dataFetcher(
                  "incidents",
                  new EntityIncidentsResolver(entityClient, this.entityIndexConfiguration)));
    }
  }

  private void configureRestrictedResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Restricted",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient)));
  }

  private void configureRoleResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Role",
        typeWiring -> typeWiring.dataFetcher("isAssignedToMe", new IsAssignedToMeResolver()));
  }

  private void configureBusinessAttributeResolver(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "BusinessAttribute",
            typeWiring ->
                typeWiring
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                    .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient)))
        .type(
            "ListBusinessAttributesResult",
            typeWiring ->
                typeWiring.dataFetcher(
                    "businessAttributes",
                    new LoadableTypeBatchResolver<>(
                        businessAttributeType,
                        (env) ->
                            ((ListBusinessAttributesResult) env.getSource())
                                .getBusinessAttributes().stream()
                                    .map(BusinessAttribute::getUrn)
                                    .collect(Collectors.toList()))));
  }

  private void configureBusinessAttributeAssociationResolver(final RuntimeWiring.Builder builder) {
    builder.type(
        "BusinessAttributeAssociation",
        typeWiring ->
            typeWiring.dataFetcher(
                "businessAttribute",
                new LoadableTypeResolver<>(
                    businessAttributeType,
                    (env) ->
                        ((BusinessAttributeAssociation) env.getSource())
                            .getBusinessAttribute()
                            .getUrn())));
  }

  private void configureConnectionResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Mutation",
        typeWiring ->
            typeWiring.dataFetcher(
                "upsertConnection",
                new UpsertConnectionResolver(connectionService, secretService)));
    builder.type(
        "Query",
        typeWiring -> typeWiring.dataFetcher("connection", getResolver(this.connectionType)));
    builder.type(
        "DataHubConnection",
        typeWiring ->
            typeWiring.dataFetcher(
                "platform",
                new LoadableTypeResolver<>(
                    this.dataPlatformType,
                    (env) -> {
                      final DataHubConnection connection = env.getSource();
                      return connection.getPlatform() != null
                          ? connection.getPlatform().getUrn()
                          : null;
                    })));
  }

  private void configureDeprecationResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Deprecation",
        typeWiring ->
            typeWiring.dataFetcher(
                "actorEntity",
                new EntityTypeResolver(
                    entityTypes, (env) -> ((Deprecation) env.getSource()).getActorEntity())));
  }

  private void configureMetadataAttributionResolver(final RuntimeWiring.Builder builder) {
    builder.type(
        "MetadataAttribution",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "actor",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((MetadataAttribution) env.getSource()).getActor()))
                .dataFetcher(
                    "source",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((MetadataAttribution) env.getSource()).getSource())));
  }

  private void configureVersionPropertiesResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "VersionProperties",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "versionSet",
                    new LoadableTypeResolver<>(
                        versionSetType,
                        (env) -> {
                          final VersionProperties versionProperties = env.getSource();
                          return versionProperties != null
                              ? versionProperties.getVersionSet().getUrn()
                              : null;
                        }))
                .dataFetcher("isHead", new VersionPropertiesIsHeadResolver()));
  }

  /**
   * Entity types that declare {@code relationships} in the schema but whose own wiring doesn't
   * register it. They resolve it from the graph like every other entity type.
   */
  private static final List<String> GENERIC_RELATIONSHIPS_TYPES =
      List.of(
          "AccessTokenMetadata",
          "BusinessAttribute",
          "DataContract",
          "DataHubConnection",
          "DataHubPageModule",
          "DataHubPageTemplate",
          "DataHubPolicy",
          "DataPlatform",
          "DataPlatformInstance",
          "DataTypeEntity",
          "EntityTypeEntity",
          "ExecutionRequest",
          "Form",
          "Post",
          "StructuredPropertyEntity",
          "Test",
          "VersionSet");

  /**
   * Adds {@code relationships} to the types' other data fetchers; the wiring merges per type. The
   * entity service lets the resolver drop deleted neighbors unless the caller asks for them.
   */
  private void configureGenericRelationshipsResolvers(final RuntimeWiring.Builder builder) {
    GENERIC_RELATIONSHIPS_TYPES.forEach(
        type ->
            builder.type(
                type,
                typeWiring ->
                    typeWiring.dataFetcher(
                        "relationships",
                        new EntityRelationshipsResultResolver(graphClient, entityService))));
  }

  private void configureVersionSetResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "VersionSet",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "latestVersion",
                    new EntityTypeResolver(
                        entityTypes, (env) -> ((VersionSet) env.getSource()).getLatestVersion()))
                .dataFetcher(
                    "versionsSearch",
                    new VersionsSearchResolver(this.entityClient, this.viewService)));
    // Both fields hold URN-only stubs; load them so nested fields such as
    // versionSet.latestVersion are populated.
    builder.type(
        "CreateVersionSnapshotResult",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "snapshot",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((CreateVersionSnapshotResult) env.getSource()).getSnapshot()))
                .dataFetcher(
                    "versionSet",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((CreateVersionSnapshotResult) env.getSource()).getVersionSet())));
    builder.type(
        "ResolvedVersion",
        typeWiring ->
            typeWiring.dataFetcher(
                "entity",
                new EntityTypeResolver(
                    entityTypes, (env) -> ((ResolvedVersion) env.getSource()).getEntity())));
  }

  private void configureMcpSettingsResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "McpServerConfig",
        typeWiring ->
            typeWiring.dataFetcher(
                "view",
                new LoadableTypeResolver<>(
                    dataHubViewType,
                    (env) ->
                        ((com.linkedin.datahub.graphql.generated.McpServerConfig) env.getSource())
                            .getViewUrn())));
  }

  private void configureGlobalHomePageSettingsResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "GlobalHomePageSettings",
        typeWiring ->
            typeWiring.dataFetcher(
                "defaultTemplate",
                new LoadableTypeResolver<>(
                    dataHubPageTemplateType,
                    (env) -> {
                      final GlobalHomePageSettings homePageSettings = env.getSource();
                      return homePageSettings.getDefaultTemplate() != null
                          ? homePageSettings.getDefaultTemplate().getUrn()
                          : null;
                    })));
  }

  private void configurePageTemplateResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "DataHubPageTemplateRow",
        typeWiring ->
            typeWiring.dataFetcher(
                "modules",
                new LoadableTypeBatchResolver<>(
                    dataHubPageModuleType,
                    (env) ->
                        ((DataHubPageTemplateRow) env.getSource())
                            .getModules().stream()
                                .map(DataHubPageModule::getUrn)
                                .collect(Collectors.toList()))));
    builder.type(
        "SummaryElement",
        typeWiring ->
            typeWiring.dataFetcher(
                "structuredProperty",
                new LoadableTypeResolver<>(
                    structuredPropertyType,
                    (env) -> {
                      final SummaryElement summaryElement = env.getSource();
                      if (summaryElement != null) {
                        return summaryElement.getStructuredProperty() != null
                            ? summaryElement.getStructuredProperty().getUrn()
                            : null;
                      }
                      return null;
                    })));

    builder.type(
        "DataHubPageModule",
        typeWiring ->
            typeWiring.dataFetcher(
                "exists", new EntityExistsResolver(entityService, featureFlags)));
  }

  private void configureDataHubFileResolvers(final RuntimeWiring.Builder builder) {
    builder
        .type(
            "CreateDataHubFileResponse",
            typeWiring ->
                typeWiring.dataFetcher(
                    "file",
                    new LoadableTypeResolver<>(
                        dataHubFileType,
                        (env) -> {
                          final CreateDataHubFileResponse response = env.getSource();
                          return response.getFile() != null ? response.getFile().getUrn() : null;
                        })))
        .type(
            "DataHubFile",
            typeWiring ->
                typeWiring
                    .dataFetcher(
                        "relationships", new EntityRelationshipsResultResolver(graphClient))
                    .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags)));
    builder.type(
        "DataHubFileInfo",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "referencedByAsset",
                    new EntityTypeResolver(
                        entityTypes,
                        (env) -> ((DataHubFileInfo) env.getSource()).getReferencedByAsset()))
                .dataFetcher(
                    "schemaField",
                    new LoadableTypeResolver<>(
                        schemaFieldType,
                        (env) -> {
                          final DataHubFileInfo fileInfo = env.getSource();
                          return fileInfo.getSchemaField() != null
                              ? fileInfo.getSchemaField().getUrn()
                              : null;
                        })));
  }

  private void configureAssetSettingsResolver(final RuntimeWiring.Builder builder) {
    builder.type(
        "AssetSummarySettingsTemplate",
        typeWiring ->
            typeWiring.dataFetcher(
                "template",
                new LoadableTypeResolver<>(
                    dataHubPageTemplateType,
                    (env) -> {
                      final AssetSummarySettingsTemplate assetSummarySettingsTemplate =
                          env.getSource();
                      if (assetSummarySettingsTemplate != null) {
                        return assetSummarySettingsTemplate.getTemplate() != null
                            ? assetSummarySettingsTemplate.getTemplate().getUrn()
                            : null;
                      }
                      return null;
                    })));
  }

  private void configureMetricResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "Metric",
        typeWiring ->
            typeWiring
                .dataFetcher(
                    "semanticModel",
                    new LoadableTypeResolver<>(
                        semanticModelType,
                        env -> {
                          final Metric m = env.getSource();
                          return m.getSemanticModel() != null
                              ? m.getSemanticModel().getUrn()
                              : null;
                        }))
                .dataFetcher(
                    "childMetrics", new MetricChildMetricsResolver(entityClient, viewService))
                .dataFetcher(
                    "parentMetric",
                    new LoadableTypeResolver<>(
                        metricType,
                        env -> {
                          final Metric m = env.getSource();
                          return m.getParentMetric() != null ? m.getParentMetric().getUrn() : null;
                        }))
                .dataFetcher("parentMetrics", new ParentMetricsResolver(entityClient))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType, env -> ((Metric) env.getSource()).getPlatform().getUrn()))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        env -> {
                          final Metric m = env.getSource();
                          return m.getDataPlatformInstance() != null
                              ? m.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
  }

  private void configureSemanticModelResolvers(final RuntimeWiring.Builder builder) {
    builder.type(
        "SemanticModel",
        typeWiring ->
            typeWiring
                .dataFetcher("metrics", new SemanticModelMetricsResolver(entityClient, viewService))
                .dataFetcher("entities", new ListSemanticModelEntitiesResolver(entityClient))
                .dataFetcher(
                    "platform",
                    new LoadableTypeResolver<>(
                        dataPlatformType,
                        env -> ((SemanticModel) env.getSource()).getPlatform().getUrn()))
                .dataFetcher(
                    "dataPlatformInstance",
                    new LoadableTypeResolver<>(
                        dataPlatformInstanceType,
                        env -> {
                          final SemanticModel sm = env.getSource();
                          return sm.getDataPlatformInstance() != null
                              ? sm.getDataPlatformInstance().getUrn()
                              : null;
                        }))
                .dataFetcher("privileges", new EntityPrivilegesResolver(entityClient))
                .dataFetcher("exists", new EntityExistsResolver(entityService, featureFlags))
                .dataFetcher("relationships", new EntityRelationshipsResultResolver(graphClient))
                .dataFetcher(
                    "lineage",
                    new EntityLineageResultResolver(
                        siblingGraphService,
                        restrictedService,
                        this.authorizationConfiguration,
                        this.featureFlags))
                .dataFetcher(
                    "relatedDocuments",
                    new com.linkedin.datahub.graphql.resolvers.knowledge.RelatedDocumentsResolver(
                        documentService, entityClient, entityIndexConfiguration)));
    builder.type(
        "SemanticModelProperties",
        typeWiring ->
            typeWiring.dataFetcher(
                "semanticModel",
                new LoadableTypeResolver<>(
                    semanticModelType,
                    env -> {
                      final SemanticModelProperties smp = env.getSource();
                      return smp.getSemanticModel() != null
                          ? smp.getSemanticModel().getUrn()
                          : null;
                    })));
  }

  private AccessTokenConfiguration resolveAccessTokenConfiguration() {
    return authenticationConfiguration.getAccessTokens() != null
        ? authenticationConfiguration.getAccessTokens()
        : AccessTokenConfiguration.defaults();
  }
}
