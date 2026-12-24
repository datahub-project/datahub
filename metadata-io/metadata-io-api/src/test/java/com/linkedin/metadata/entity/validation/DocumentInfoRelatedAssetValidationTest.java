package com.linkedin.metadata.entity.validation;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.knowledge.DocumentContents;
import com.linkedin.knowledge.DocumentInfo;
import com.linkedin.knowledge.DocumentState;
import com.linkedin.knowledge.DocumentStatus;
import com.linkedin.knowledge.RelatedAsset;
import com.linkedin.knowledge.RelatedAssetArray;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Pins the {@code RelatedAsset} relationship whitelist on {@code DocumentInfo.relatedAssets}, which
 * {@link com.linkedin.metadata.utils.EntityRegistryUrnValidator} enforces on every write.
 */
public class DocumentInfoRelatedAssetValidationTest {

  private static final Urn DOCUMENT_URN = UrnUtils.getUrn("urn:li:document:test-document");

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final EntityRegistry entityRegistry = opContext.getEntityRegistry();
  private AspectRetriever aspectRetriever;

  @BeforeClass
  public void setUp() {
    aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
  }

  @DataProvider(name = "validRelatedAssetUrns")
  public Object[][] validRelatedAssetUrns() {
    return new Object[][] {
      {"dataset", UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,example.table,PROD)")},
      {
        "metric", UrnUtils.getUrn("urn:li:metric:(urn:li:dataPlatform:dbt,analytics.model,revenue)")
      },
      {
        "semanticModel",
        UrnUtils.getUrn(
            "urn:li:semanticModel:(urn:li:dataPlatform:dbt,analytics.orders_model,my_model)")
      }
    };
  }

  @Test(dataProvider = "validRelatedAssetUrns")
  public void testRelatedAssetAcceptsWhitelistedTypes(String label, Urn assetUrn) {
    try {
      validate(assetUrn);
    } catch (ValidationException e) {
      fail(
          "Expected "
              + label
              + " URN to be a valid RelatedAsset destination, but validation failed: "
              + e.getMessage(),
          e);
    }
  }

  @Test
  public void testRelatedAssetRejectsNonWhitelistedType() {
    try {
      validate(UrnUtils.getUrn("urn:li:corpuser:alice@example.com"));
      fail("Expected ValidationException for corpuser URN in DocumentInfo.relatedAssets");
    } catch (ValidationException e) {
      assertTrue(
          e.getMessage().contains("/relatedAssets/0/asset"),
          "Expected error message to reference the offending field path. Got: " + e.getMessage());
    }
  }

  private void validate(Urn assetUrn) {
    final EntitySpec documentSpec = entityRegistry.getEntitySpec("document");
    ValidationApiUtils.validateRecordTemplate(
        documentSpec, DOCUMENT_URN, buildDocumentInfo(assetUrn), aspectRetriever);
  }

  private static DocumentInfo buildDocumentInfo(Urn assetUrn) {
    final AuditStamp stamp =
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"));
    final RelatedAssetArray relatedAssets = new RelatedAssetArray();
    relatedAssets.add(new RelatedAsset().setAsset(assetUrn));
    return new DocumentInfo()
        .setTitle("Test Document")
        .setContents(new DocumentContents().setText("body"))
        .setStatus(new DocumentStatus().setState(DocumentState.PUBLISHED))
        .setCreated(stamp)
        .setLastModified(stamp)
        .setRelatedAssets(relatedAssets);
  }
}
