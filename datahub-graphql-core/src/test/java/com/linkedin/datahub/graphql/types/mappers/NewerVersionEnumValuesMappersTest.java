package com.linkedin.datahub.graphql.types.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.ChangeAuditStamps;
import com.linkedin.common.Cost;
import com.linkedin.common.CostType;
import com.linkedin.common.CostValue;
import com.linkedin.common.Operation;
import com.linkedin.common.OperationSourceType;
import com.linkedin.common.OperationType;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.graphql.generated.DataPlatform;
import com.linkedin.datahub.graphql.generated.IntendedUserType;
import com.linkedin.datahub.graphql.generated.MLFeatureDataType;
import com.linkedin.datahub.graphql.generated.MLModel;
import com.linkedin.datahub.graphql.generated.Notebook;
import com.linkedin.datahub.graphql.generated.PageModuleScope;
import com.linkedin.datahub.graphql.generated.PlatformType;
import com.linkedin.datahub.graphql.generated.SourceCodeUrlType;
import com.linkedin.datahub.graphql.types.common.mappers.OperationMapper;
import com.linkedin.datahub.graphql.types.corpuser.mappers.CorpUserStatusMapper;
import com.linkedin.datahub.graphql.types.dataplatform.mappers.DataPlatformMapper;
import com.linkedin.datahub.graphql.types.mlmodel.mappers.IntendedUseMapper;
import com.linkedin.datahub.graphql.types.mlmodel.mappers.MLFeaturePropertiesMapper;
import com.linkedin.datahub.graphql.types.mlmodel.mappers.MLModelMapper;
import com.linkedin.datahub.graphql.types.module.PageModuleVisibilityMapper;
import com.linkedin.datahub.graphql.types.notebook.mappers.NotebookMapper;
import com.linkedin.datahub.graphql.types.query.QueryMapper;
import com.linkedin.dataplatform.DataPlatformInfo;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.key.DataPlatformKey;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.ml.metadata.IntendedUse;
import com.linkedin.ml.metadata.IntendedUserTypeArray;
import com.linkedin.ml.metadata.MLFeatureProperties;
import com.linkedin.ml.metadata.SourceCode;
import com.linkedin.ml.metadata.SourceCodeUrl;
import com.linkedin.ml.metadata.SourceCodeUrlArray;
import com.linkedin.module.DataHubPageModuleVisibility;
import com.linkedin.notebook.NotebookCell;
import com.linkedin.notebook.NotebookCellArray;
import com.linkedin.notebook.NotebookCellType;
import com.linkedin.notebook.NotebookContent;
import com.linkedin.notebook.TextCell;
import com.linkedin.query.QueryLanguage;
import com.linkedin.query.QueryProperties;
import com.linkedin.query.QuerySource;
import com.linkedin.query.QueryStatement;
import java.util.List;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

/**
 * Mappers reading an enum value only a newer version defines (read after a rollback): with enum
 * tolerance on, an existing fallback, null, or leaving the value or its holder out; with it off,
 * they fail as before.
 */
public class NewerVersionEnumValuesMappersTest {

  private static final Urn FEATURE_URN =
      UrnUtils.getUrn("urn:li:mlFeature:(test-namespace,test-feature)");
  private static final String NEWER = "VALUE_FROM_NEWER_BUILD";

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testTolerantMapsToFallbackNullOrLeavesOut() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    com.linkedin.datahub.graphql.generated.Operation operation =
        OperationMapper.map(null, envelopedTimeseries(newerOperation()));
    assertEquals(
        operation.getOperationType(), com.linkedin.datahub.graphql.generated.OperationType.UNKNOWN);
    assertNull(operation.getSourceType());

    assertEquals(
        MLFeaturePropertiesMapper.map(null, newerFeatureProperties(), FEATURE_URN).getDataType(),
        MLFeatureDataType.UNKNOWN);

    assertEquals(
        IntendedUseMapper.map(null, newerIntendedUse()).getPrimaryUsers(),
        List.of(IntendedUserType.ENTERPRISE));

    DataPlatform platform = DataPlatformMapper.map(null, newerPlatform());
    assertNotNull(platform.getProperties());
    assertEquals(platform.getProperties().getType(), PlatformType.OTHERS);

    // A shared module must not read as PERSONAL: the UI would delete it on removal.
    assertEquals(
        PageModuleVisibilityMapper.map(newerModuleVisibility()).getScope(), PageModuleScope.GLOBAL);

    Notebook notebook = NotebookMapper.map(null, newerNotebook());
    assertEquals(notebook.getContent().getCells().size(), 1);
    assertEquals(notebook.getContent().getCells().get(0).getTextCell().getCellId(), "known");

    // The source and language are required, so the query's properties are left out.
    assertNull(QueryMapper.map(null, newerQuery("source")).getProperties());
    assertNull(QueryMapper.map(null, newerQuery("language")).getProperties());

    // The cost type is required, so the cost is left out; a source code url with a newer type is
    // left out of the list.
    MLModel model = MLModelMapper.map(null, newerModel("cost"));
    assertNull(model.getCost());
    assertEquals(model.getSourceCode().getSourceCode().size(), 2);
    model = MLModelMapper.map(null, newerModel("sourceCode"));
    assertNotNull(model.getCost());
    assertEquals(model.getSourceCode().getSourceCode().size(), 1);
    assertEquals(
        model.getSourceCode().getSourceCode().get(0).getType(),
        SourceCodeUrlType.ML_MODEL_SOURCE_CODE);
  }

  @Test
  public void testStrictStillFails() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    com.linkedin.metadata.aspect.EnvelopedAspect operation = envelopedTimeseries(newerOperation());
    assertThrows(IllegalArgumentException.class, () -> OperationMapper.map(null, operation));
    MLFeatureProperties featureProperties = newerFeatureProperties();
    assertThrows(
        IllegalArgumentException.class,
        () -> MLFeaturePropertiesMapper.map(null, featureProperties, FEATURE_URN));
    IntendedUse intendedUse = newerIntendedUse();
    assertThrows(IllegalArgumentException.class, () -> IntendedUseMapper.map(null, intendedUse));
    EntityResponse platform = newerPlatform();
    assertThrows(IllegalArgumentException.class, () -> DataPlatformMapper.map(null, platform));
    DataHubPageModuleVisibility visibility = newerModuleVisibility();
    assertThrows(IllegalArgumentException.class, () -> PageModuleVisibilityMapper.map(visibility));
    EntityResponse notebook = newerNotebook();
    assertThrows(IllegalArgumentException.class, () -> NotebookMapper.map(null, notebook));
    EntityResponse query = newerQuery("language");
    assertThrows(IllegalArgumentException.class, () -> QueryMapper.map(null, query));
    EntityResponse modelCost = newerModel("cost");
    assertThrows(IllegalArgumentException.class, () -> MLModelMapper.map(null, modelCost));
    EntityResponse modelSourceCode = newerModel("sourceCode");
    assertThrows(IllegalArgumentException.class, () -> MLModelMapper.map(null, modelSourceCode));
  }

  @Test
  public void testUserStatusFromNewerVersion() {
    com.linkedin.identity.CorpUserStatus status =
        new com.linkedin.identity.CorpUserStatus()
            .setStatus("STATUS_FROM_NEWER_BUILD")
            .setLastModified(
                new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:a")));
    // The status field is optional, so it shows as null.
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    assertNull(CorpUserStatusMapper.map(null, status));

    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    assertThrows(IllegalArgumentException.class, () -> CorpUserStatusMapper.map(null, status));
  }

  private static Operation newerOperation() {
    Operation operation =
        new Operation()
            .setTimestampMillis(1L)
            .setLastUpdatedTimestamp(1L)
            .setOperationType(OperationType.INSERT)
            .setSourceType(OperationSourceType.DATA_PLATFORM);
    operation.data().put("operationType", NEWER);
    operation.data().put("sourceType", NEWER);
    return operation;
  }

  private static MLFeatureProperties newerFeatureProperties() {
    MLFeatureProperties properties =
        new MLFeatureProperties().setDataType(com.linkedin.common.MLFeatureDataType.NOMINAL);
    properties.data().put("dataType", NEWER);
    return properties;
  }

  private static IntendedUse newerIntendedUse() {
    IntendedUse intendedUse =
        new IntendedUse()
            .setPrimaryUsers(
                new IntendedUserTypeArray(
                    List.of(com.linkedin.ml.metadata.IntendedUserType.ENTERPRISE)));
    intendedUse.getPrimaryUsers().data().add(NEWER);
    return intendedUse;
  }

  private static DataHubPageModuleVisibility newerModuleVisibility() {
    DataHubPageModuleVisibility visibility =
        new DataHubPageModuleVisibility().setScope(com.linkedin.module.PageModuleScope.PERSONAL);
    visibility.data().put("scope", NEWER);
    return visibility;
  }

  private static EntityResponse newerPlatform() {
    DataPlatformInfo info =
        new DataPlatformInfo()
            .setName("test")
            .setType(com.linkedin.dataplatform.PlatformType.RELATIONAL_DB)
            .setDatasetNameDelimiter(".");
    info.data().put("type", NEWER);
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(
        Constants.DATA_PLATFORM_KEY_ASPECT_NAME,
        envelope(new DataPlatformKey().setPlatformName("test")));
    aspects.put(Constants.DATA_PLATFORM_INFO_ASPECT_NAME, envelope(info));
    return new EntityResponse()
        .setUrn(UrnUtils.getUrn("urn:li:dataPlatform:test"))
        .setEntityName(Constants.DATA_PLATFORM_ENTITY_NAME)
        .setAspects(aspects);
  }

  private static EntityResponse newerNotebook() {
    NotebookCell newer = textCell("newer");
    newer.data().put("type", NEWER);
    NotebookContent content =
        new NotebookContent().setCells(new NotebookCellArray(List.of(textCell("known"), newer)));
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(Constants.NOTEBOOK_CONTENT_ASPECT_NAME, envelope(content));
    return new EntityResponse()
        .setUrn(UrnUtils.getUrn("urn:li:notebook:(querybook,1)"))
        .setEntityName(Constants.NOTEBOOK_ENTITY_NAME)
        .setAspects(aspects);
  }

  /** A query whose source, or statement language, only a newer version defines. */
  private static EntityResponse newerQuery(String newerField) {
    AuditStamp stamp = new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:a"));
    QueryProperties properties =
        new QueryProperties()
            .setSource(QuerySource.MANUAL)
            .setStatement(new QueryStatement().setValue("SELECT 1").setLanguage(QueryLanguage.SQL))
            .setCreated(stamp)
            .setLastModified(stamp);
    if (newerField.equals("source")) {
      properties.data().put("source", NEWER);
    } else {
      properties.getStatement().data().put("language", NEWER);
    }
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(Constants.QUERY_PROPERTIES_ASPECT_NAME, envelope(properties));
    return new EntityResponse()
        .setUrn(UrnUtils.getUrn("urn:li:query:test"))
        .setEntityName(Constants.QUERY_ENTITY_NAME)
        .setAspects(aspects);
  }

  /**
   * An ML model whose cost type, or the type of one source code url, only a newer version defines.
   */
  private static EntityResponse newerModel(String newerField) {
    Cost cost =
        new Cost().setCostType(CostType.ORG_COST_TYPE).setCost(CostValue.createWithCostCode("c"));
    SourceCodeUrl known =
        new SourceCodeUrl()
            .setType(com.linkedin.ml.metadata.SourceCodeUrlType.ML_MODEL_SOURCE_CODE)
            .setSourceCodeUrl(new Url("https://example.com/model"));
    SourceCodeUrl second =
        new SourceCodeUrl()
            .setType(com.linkedin.ml.metadata.SourceCodeUrlType.TRAINING_PIPELINE_SOURCE_CODE)
            .setSourceCodeUrl(new Url("https://example.com/training"));
    if (newerField.equals("cost")) {
      cost.data().put("costType", NEWER);
    } else {
      second.data().put("type", NEWER);
    }
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(Constants.COST_ASPECT_NAME, envelope(cost));
    aspects.put(
        Constants.SOURCE_CODE_ASPECT_NAME,
        envelope(new SourceCode().setSourceCode(new SourceCodeUrlArray(List.of(known, second)))));
    return new EntityResponse()
        .setUrn(UrnUtils.getUrn("urn:li:mlModel:(urn:li:dataPlatform:test,model,PROD)"))
        .setEntityName(Constants.ML_MODEL_ENTITY_NAME)
        .setAspects(aspects);
  }

  private static NotebookCell textCell(String cellId) {
    AuditStamp stamp = new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:a"));
    return new NotebookCell()
        .setType(NotebookCellType.TEXT_CELL)
        .setTextCell(
            new TextCell()
                .setCellId(cellId)
                .setText("text")
                .setChangeAuditStamps(
                    new ChangeAuditStamps().setCreated(stamp).setLastModified(stamp)));
  }

  private static EnvelopedAspect envelope(RecordTemplate aspect) {
    return new EnvelopedAspect().setValue(new Aspect(aspect.data()));
  }

  /** A timeseries aspect as the timeseries service returns it, serialized. */
  private static com.linkedin.metadata.aspect.EnvelopedAspect envelopedTimeseries(
      RecordTemplate aspect) {
    return new com.linkedin.metadata.aspect.EnvelopedAspect()
        .setAspect(GenericRecordUtils.serializeAspect(aspect));
  }
}
