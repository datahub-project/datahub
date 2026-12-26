package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.authorization.ApiOperation;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DataPlatformConnectionAuthorizationValidatorTest {

  private static final Urn CONNECTION =
      UrnUtils.getUrn("urn:li:dataPlatformConnection:(urn:li:dataPlatform:postgres,abc)");

  private DataPlatformConnectionAuthorizationValidator validator;
  private AuthorizationSession session;
  private MockedStatic<AuthUtil> authUtil;

  @BeforeMethod
  public void setUp() {
    authUtil = Mockito.mockStatic(AuthUtil.class);
    session = mock(AuthorizationSession.class);
    validator =
        new DataPlatformConnectionAuthorizationValidator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(DataPlatformConnectionAuthorizationValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT", "PATCH", "DELETE"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                                .aspectName("*")
                                .build()))
                    .build());
  }

  @AfterMethod
  public void tearDown() {
    authUtil.close();
  }

  @Test
  public void testHidingAClaimNeedsTheManagePrivilege() {
    manage(false);
    assertTrue(refused(STATUS_ASPECT_NAME, ChangeType.UPSERT));
    manage(true);
    assertFalse(refused(STATUS_ASPECT_NAME, ChangeType.UPSERT));
  }

  @Test
  public void testDeletingAClaimNeedsTheManagePrivilege() {
    manage(false);
    assertTrue(refused(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME, ChangeType.DELETE));
    assertTrue(refused(DATA_PLATFORM_CONNECTION_KEY_ASPECT_NAME, ChangeType.DELETE));
    manage(true);
    assertFalse(refused(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME, ChangeType.DELETE));
  }

  @Test
  public void testTheServerItselfIsNotChecked() {
    manage(false);
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);

    assertTrue(
        validator
            .validateProposedAspectsWithAuth(
                system,
                List.of(item(STATUS_ASPECT_NAME, ChangeType.UPSERT)),
                TestOperationContexts.systemContextNoSearchAuthorization().getRetrieverContext(),
                session)
            .findAny()
            .isEmpty());
  }

  private void manage(boolean allowed) {
    authUtil
        .when(
            () ->
                AuthUtil.isAPIAuthorizedEntityType(
                    session, ApiOperation.CREATE, INGESTION_SOURCE_ENTITY_NAME))
        .thenReturn(allowed);
  }

  private boolean refused(String aspectName, ChangeType changeType) {
    return validator
        .validateProposedAspectsWithAuth(
            OperationFingerprint.EMPTY,
            List.of(item(aspectName, changeType)),
            TestOperationContexts.systemContextNoSearchAuthorization().getRetrieverContext(),
            session)
        .findAny()
        .isPresent();
  }

  private static BatchItem item(String aspectName, ChangeType changeType) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(CONNECTION);
    when(item.getAspectName()).thenReturn(aspectName);
    when(item.getChangeType()).thenReturn(changeType);
    return item;
  }
}
