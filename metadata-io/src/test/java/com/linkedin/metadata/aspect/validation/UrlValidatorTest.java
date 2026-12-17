package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Embed;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.InstitutionalMemoryMetadataArray;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.identity.CorpGroupEditableInfo;
import com.linkedin.identity.CorpUserEditableInfo;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.test.metadata.aspect.batch.TestPatchMCP;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UrlValidatorTest {
  private static final Urn TEST_USER_URN = UrnUtils.getUrn("urn:li:corpuser:testUser");
  private static final Urn TEST_GROUP_URN = UrnUtils.getUrn("urn:li:corpGroup:testGroup");
  private static final Urn TEST_DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_table,PROD)");
  private static final Urn TEST_CHART_URN = UrnUtils.getUrn("urn:li:chart:(looker,my_chart)");
  private static final Urn TEST_DASHBOARD_URN =
      UrnUtils.getUrn("urn:li:dashboard:(looker,my_dashboard)");

  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(UrlValidator.class.getName())
          .enabled(true)
          .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH"))
          .supportedEntityAspectNames(
              List.of(
                  new AspectPluginConfig.EntityAspectName(
                      CORP_USER_ENTITY_NAME, CORP_USER_EDITABLE_INFO_ASPECT_NAME),
                  new AspectPluginConfig.EntityAspectName(
                      CORP_GROUP_ENTITY_NAME, CORP_GROUP_EDITABLE_INFO_ASPECT_NAME),
                  new AspectPluginConfig.EntityAspectName(DATASET_ENTITY_NAME, EMBED_ASPECT_NAME),
                  new AspectPluginConfig.EntityAspectName(CHART_ENTITY_NAME, EMBED_ASPECT_NAME),
                  new AspectPluginConfig.EntityAspectName(DASHBOARD_ENTITY_NAME, EMBED_ASPECT_NAME),
                  new AspectPluginConfig.EntityAspectName("*", INSTITUTIONAL_MEMORY_ASPECT_NAME)))
          .build();

  @Mock private RetrieverContext mockRetrieverContext;
  @Mock private AspectRetriever mockAspectRetriever;

  private EntityRegistry entityRegistry;
  private UrlValidator validator;

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    entityRegistry = new TestEntityRegistry();
    validator = new UrlValidator();
    validator.setConfig(TEST_PLUGIN_CONFIG);
    when(mockRetrieverContext.getAspectRetriever()).thenReturn(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
  }

  @Test
  public void testValidHttpsUrl() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://example.com/photo.png"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Valid HTTPS URL should pass validation");
  }

  @Test
  public void testDefaultAvatarPathAllowed() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("assets/platforms/default_avatar.png"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Default avatar relative path should pass validation");
  }

  @Test
  public void testEmptyPictureLinkAllowed() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url(""));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Empty pictureLink should pass validation (user clearing profile image)");
  }

  @Test
  public void testHttpUrlRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("http://example.com/photo.png"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "HTTP URL should be rejected (only HTTPS allowed)");
  }

  @Test
  public void testJavascriptSchemeRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("javascript:alert(1)"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "javascript: scheme should be rejected");
  }

  @Test
  public void testDataSchemeRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("data:image/png;base64,iVBORw0KGgo="));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "data: scheme should be rejected");
  }

  @Test
  public void testFileSchemeRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("file:///etc/passwd"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "file: scheme should be rejected");
  }

  @Test
  public void testLocalhostRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://localhost/secret"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "localhost should be rejected");
  }

  @Test
  public void testCloudMetadataEndpointRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://169.254.169.254/latest/meta-data/"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Cloud metadata endpoint (169.254.169.254) should be rejected");
  }

  @Test
  public void testLoopbackIpRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://127.0.0.1/admin"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Loopback IP (127.0.0.1) should be rejected");
  }

  @Test
  public void testPrivateNetworkIpRejected() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://192.168.1.1/image.png"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Private network IP (192.168.x.x) should be rejected");
  }

  @Test
  public void testCorpGroupEditableInfoValidated() {
    CorpGroupEditableInfo info = new CorpGroupEditableInfo();
    info.setPictureLink(new Url("http://example.com/photo.png"));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_GROUP_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_GROUP_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_GROUP_URN.getEntityType())
                                .getAspectSpec(CORP_GROUP_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Corp group pictureLink should also be validated (HTTP rejected)");
  }

  // --- Embed renderUrl tests (scheme-allowlist only: http/https allowed, internal hosts allowed)
  // ---

  private long validateEmbedRenderUrl(String renderUrl) {
    return validateEmbedRenderUrl(TEST_DATASET_URN, renderUrl);
  }

  private long validateEmbedRenderUrl(Urn urn, String renderUrl) {
    Embed embed = new Embed();
    embed.setRenderUrl(renderUrl);
    return validator
        .validateProposed(
            OperationFingerprint.EMPTY,
            Set.of(
                TestMCP.builder()
                    .changeType(ChangeType.UPSERT)
                    .urn(urn)
                    .entitySpec(entityRegistry.getEntitySpec(urn.getEntityType()))
                    .aspectSpec(
                        entityRegistry
                            .getEntitySpec(urn.getEntityType())
                            .getAspectSpec(EMBED_ASPECT_NAME))
                    .recordTemplate(embed)
                    .build()),
            mockRetrieverContext,
            null)
        .count();
  }

  private long validateEmbedPatch(Urn urn, String renderUrl) {
    String ops = "[{\"op\":\"add\",\"path\":\"/renderUrl\",\"value\":\"" + renderUrl + "\"}]";
    return validator
        .validateProposed(
            OperationFingerprint.EMPTY,
            Set.of(TestPatchMCP.of(urn, EMBED_ASPECT_NAME, ops)),
            mockRetrieverContext,
            null)
        .count();
  }

  @Test
  public void testEmbedJavascriptSchemeRejected() {
    assertEquals(
        validateEmbedRenderUrl("javascript:alert(document.cookie)"),
        1,
        "javascript: renderUrl should be rejected (stored XSS guard)");
  }

  @Test
  public void testEmbedHttpsAccepted() {
    assertEquals(
        validateEmbedRenderUrl("https://bi.example.com/dashboard/1"),
        0,
        "HTTPS renderUrl should be accepted");
  }

  @Test
  public void testEmbedHttpInternalHostAccepted() {
    // Unlike pictureLink validation, embeds intentionally allow HTTP and internal hosts so that
    // self-hosted/internal BI tools can be embedded. A private IP that pictureLink would reject
    // must pass here.
    assertEquals(
        validateEmbedRenderUrl("http://192.168.1.10/dashboard"),
        0,
        "HTTP renderUrl to an internal host should be accepted for embeds");
  }

  @Test
  public void testEmbedBlankRenderUrlAllowed() {
    assertEquals(validateEmbedRenderUrl(""), 0, "Blank renderUrl (clearing the embed) is allowed");
  }

  @Test
  public void testEmbedFtpAndMailtoAccepted() {
    // The embed allowlist mirrors the frontend safeUrl allowlist (http/https/ftp/mailto) so the
    // write-time check and the render-time guard agree. ftp:/mailto: are inert (not XSS vectors).
    assertEquals(validateEmbedRenderUrl("ftp://files.example.com/report"), 0, "ftp: is allowed");
    assertEquals(validateEmbedRenderUrl("mailto:team@example.com"), 0, "mailto: is allowed");
  }

  @Test
  public void testEmbedDataSchemeRejected() {
    assertEquals(
        validateEmbedRenderUrl("data:text/html,<script>alert(1)</script>"),
        1,
        "data: renderUrl should be rejected (stored XSS guard)");
  }

  @Test
  public void testEmbedRenderUrlValidatedForChartAndDashboard() {
    // The validator is registered for chart and dashboard embeds too, not just dataset.
    assertEquals(
        validateEmbedRenderUrl(TEST_CHART_URN, "javascript:alert(1)"),
        1,
        "javascript: renderUrl on a chart embed should be rejected");
    assertEquals(
        validateEmbedRenderUrl(TEST_CHART_URN, "https://bi.example.com/chart/1"),
        0,
        "HTTPS renderUrl on a chart embed should be accepted");
    assertEquals(
        validateEmbedRenderUrl(TEST_DASHBOARD_URN, "javascript:alert(1)"),
        1,
        "javascript: renderUrl on a dashboard embed should be rejected");
    assertEquals(
        validateEmbedRenderUrl(TEST_DASHBOARD_URN, "https://bi.example.com/dash/1"),
        0,
        "HTTPS renderUrl on a dashboard embed should be accepted");
  }

  @Test
  public void testEmbedPatchJavascriptSchemeRejected() {
    // A PATCH carries only the delta (getAspect is null), so this covers the generic PATCH path
    // that would otherwise bypass the stored-XSS guard.
    assertEquals(
        validateEmbedPatch(TEST_DATASET_URN, "javascript:alert(document.cookie)"),
        1,
        "javascript: renderUrl set via PATCH should be rejected");
  }

  @Test
  public void testEmbedPatchHttpsAccepted() {
    assertEquals(
        validateEmbedPatch(TEST_DATASET_URN, "https://bi.example.com/dashboard/1"),
        0,
        "HTTPS renderUrl set via PATCH should be accepted");
  }

  @Test
  public void testIsInternalHost() {
    assertTrue(UrlValidator.isInternalHost("localhost"));
    assertTrue(UrlValidator.isInternalHost("127.0.0.1"));
    assertTrue(UrlValidator.isInternalHost("::1"));
    assertTrue(UrlValidator.isInternalHost("169.254.169.254"));
    assertTrue(UrlValidator.isInternalHost("192.168.1.1"));
    assertTrue(UrlValidator.isInternalHost("10.0.0.1"));
    assertFalse(UrlValidator.isInternalHost("example.com"));
    assertFalse(UrlValidator.isInternalHost("github.com"));
  }

  // --- Configuration tests ---

  @Test
  public void testAllowHttpWhenConfigured() {
    UrlValidator httpValidator = new UrlValidator();
    httpValidator.setConfig(TEST_PLUGIN_CONFIG);
    httpValidator.setAllowHttp(true);

    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("http://example.com/photo.png"));

    assertEquals(
        httpValidator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "HTTP URL should pass when allowHttp is true");
  }

  @Test
  public void testExtraDenyHostsBlocked() {
    UrlValidator customValidator = new UrlValidator();
    customValidator.setConfig(TEST_PLUGIN_CONFIG);
    customValidator.setExtraDenyHostsList(List.of("blocked.example.com", "evil.corp"));

    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://blocked.example.com/photo.png"));

    assertEquals(
        customValidator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Extra deny host should be blocked");
  }

  @Test
  public void testExtraDenyHostsCaseInsensitive() {
    UrlValidator customValidator = new UrlValidator();
    customValidator.setConfig(TEST_PLUGIN_CONFIG);
    customValidator.setExtraDenyHostsList(List.of("BLOCKED.Example.COM"));

    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://blocked.example.com/photo.png"));

    assertEquals(
        customValidator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_USER_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_USER_URN.getEntityType())
                                .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
                        .recordTemplate(info)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Extra deny hosts should be case-insensitive");
  }

  @Test
  public void testInstitutionalMemoryJavascriptSchemeRejected() {
    assertEquals(
        validateInstitutionalMemory("javascript:alert(1)"),
        1,
        "javascript: institutional-memory links should be rejected");
  }

  @Test
  public void testInstitutionalMemoryHttpsAccepted() {
    assertEquals(
        validateInstitutionalMemory("https://example.com/docs"),
        0,
        "HTTPS institutional-memory links should be accepted");
  }

  @Test
  public void testInstitutionalMemoryPatchRejectsDisallowedScheme() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/elements/javascript:alert(1)/docs\","
            + "\"value\":{\"url\":\"javascript:alert(1)\",\"description\":\"docs\"}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_DATASET_URN, INSTITUTIONAL_MEMORY_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "javascript: links set via PATCH should be rejected");
  }

  @Test
  public void testInstitutionalMemoryPatchAcceptsHttps() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/elements/https:~1~1example.com~1docs/docs\","
            + "\"value\":{\"url\":\"https://example.com/docs\",\"description\":\"docs\"}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_DATASET_URN, INSTITUTIONAL_MEMORY_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "HTTPS links set via PATCH should be accepted");
  }

  @Test
  public void testInstitutionalMemoryPatchOfAllLinksForAUrlRejectsDisallowedScheme() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/elements/javascript:alert(1)\","
            + "\"value\":{\"docs\":{\"url\":\"javascript:alert(1)\",\"description\":\"docs\"}}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_DATASET_URN, INSTITUTIONAL_MEMORY_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "a link nested under its URL key must be checked like a direct one");
  }

  @Test
  public void testInstitutionalMemoryPatchChecksLinksDescribedAsUrlOrElements() {
    // The descriptions are map keys here, so they must not be mistaken for the link's own fields.
    for (String description : List.of("url", "elements")) {
      String ops =
          "[{\"op\":\"add\",\"path\":\"/elements/javascript:alert(1)\",\"value\":{\""
              + description
              + "\":{\"url\":\"javascript:alert(1)\",\"description\":\""
              + description
              + "\"}}}]";
      assertEquals(
          validator
              .validateProposed(
                  OperationFingerprint.EMPTY,
                  Set.of(TestPatchMCP.of(TEST_DATASET_URN, INSTITUTIONAL_MEMORY_ASPECT_NAME, ops)),
                  mockRetrieverContext,
                  null)
              .count(),
          1,
          "a link described as '" + description + "' must still be checked");
    }
  }

  @Test
  public void testInstitutionalMemoryPatchAcceptsAppendWithAValidUrl() {
    // The URL comes from the value here; the path key is not a URL and must not be checked as one.
    String ops =
        "[{\"op\":\"add\",\"path\":\"/elements/-\","
            + "\"value\":{\"url\":\"https://example.com/docs\",\"description\":\"docs\"}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_DATASET_URN, INSTITUTIONAL_MEMORY_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        0);
  }

  private long validateInstitutionalMemory(String url) {
    InstitutionalMemoryMetadata element = new InstitutionalMemoryMetadata();
    element.setUrl(new Url(url));
    element.setDescription("docs");
    InstitutionalMemoryMetadataArray elements = new InstitutionalMemoryMetadataArray();
    elements.add(element);
    InstitutionalMemory memory = new InstitutionalMemory();
    memory.setElements(elements);
    return validator
        .validateProposed(
            OperationFingerprint.EMPTY,
            Set.of(
                TestMCP.builder()
                    .changeType(ChangeType.UPSERT)
                    .urn(TEST_DATASET_URN)
                    .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
                    .aspectSpec(
                        entityRegistry
                            .getEntitySpec(TEST_DATASET_URN.getEntityType())
                            .getAspectSpec(INSTITUTIONAL_MEMORY_ASPECT_NAME))
                    .recordTemplate(memory)
                    .build()),
            mockRetrieverContext,
            null)
        .count();
  }

  /**
   * A PATCH carries no aspect at proposal time; the picture link it sets is checked on the patched
   * result at pre-commit. Other writes are not checked twice.
   */
  @Test
  public void testInternalPictureLinkRejectedOnPatchedResult() {
    CorpUserEditableInfo info = new CorpUserEditableInfo();
    info.setPictureLink(new Url("https://169.254.169.254/latest/meta-data/"));
    TestMCP upsert =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(TEST_USER_URN)
            .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(TEST_USER_URN.getEntityType())
                    .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
            .recordTemplate(info)
            .build();
    TestMCP patched =
        upsert.toBuilder()
            .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.PATCH))
            .build();

    assertEquals(
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.<ChangeMCP>of(patched), mockRetrieverContext)
            .count(),
        1);
    assertEquals(
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.<ChangeMCP>of(upsert), mockRetrieverContext)
            .count(),
        0);
  }

  /**
   * Patch ops can set a link's URL through a map key or a move or copy op, which the proposal-time
   * check does not see, so the patched result is checked too. Links the patch left alone are not.
   */
  @Test
  public void testInstitutionalMemoryLinkRejectedOnPatchedResult() {
    InstitutionalMemory stored = institutionalMemory("javascript:alert(1)");
    InstitutionalMemory patched = institutionalMemory("javascript:alert(1)", "javascript:alert(2)");

    assertEquals(preCommitCount(patchedInstitutionalMemory(stored, null)), 1);
    assertEquals(
        preCommitCount(patchedInstitutionalMemory(patched, stored)),
        1,
        "the link the patch added must be checked");
    assertEquals(
        preCommitCount(patchedInstitutionalMemory(stored, stored)),
        0,
        "a stored link the patch left alone must not block it");
  }

  /**
   * Through the real patch pipeline: a PATCH whose link URL is only a map key passes the
   * proposal-time check, and applying it with the institutional memory template produces a link
   * that the pre-commit check on the patched result rejects.
   */
  @Test
  public void testUrlFromAPatchKeyIsRejectedAfterTheRealPatchIsApplied() {
    EntityRegistry registry = TestOperationContexts.defaultEntityRegistry();
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(registry);
    RetrieverContext context = mock(RetrieverContext.class);
    when(context.getAspectRetriever()).thenReturn(retriever);

    PatchItemImpl bad = keyOnlyLinkPatch("javascript:alert(1)", registry);
    assertEquals(
        validator.validateProposed(OperationFingerprint.EMPTY, Set.of(bad), context, null).count(),
        0,
        "the proposal-time check cannot see a URL that is only a map key");
    ChangeItemImpl applied = bad.applyPatch(null, retriever);
    assertEquals(
        new InstitutionalMemory(applied.getRecordTemplate().data())
            .getElements()
            .get(0)
            .getUrl()
            .toString(),
        "javascript:alert(1)");
    assertEquals(
        validator
            .validatePreCommit(OperationFingerprint.EMPTY, List.<ChangeMCP>of(applied), context)
            .count(),
        1);

    ChangeItemImpl good =
        keyOnlyLinkPatch("https:~1~1example.com~1docs", registry).applyPatch(null, retriever);
    assertEquals(
        validator
            .validatePreCommit(OperationFingerprint.EMPTY, List.<ChangeMCP>of(good), context)
            .count(),
        0);
  }

  private static PatchItemImpl keyOnlyLinkPatch(String urlKey, EntityRegistry registry) {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/elements/"
            + urlKey
            + "/docs\",\"value\":{\"createStamp\":{\"time\":0,"
            + "\"actor\":\"urn:li:corpuser:datahub\"}}}]";
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(TEST_DATASET_URN)
            .setEntityType(TEST_DATASET_URN.getEntityType())
            .setAspectName(INSTITUTIONAL_MEMORY_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(
                new GenericAspect()
                    .setContentType("application/json")
                    .setValue(ByteString.copyString(ops, StandardCharsets.UTF_8)));
    return PatchItemImpl.builder().build(mcp, AuditStampUtils.createDefaultAuditStamp(), registry);
  }

  private long preCommitCount(TestMCP item) {
    return validator
        .validatePreCommit(
            OperationFingerprint.EMPTY, List.<ChangeMCP>of(item), mockRetrieverContext)
        .count();
  }

  private TestMCP patchedInstitutionalMemory(
      InstitutionalMemory memory, @Nullable InstitutionalMemory previous) {
    return TestMCP.builder()
        .changeType(ChangeType.UPSERT)
        .urn(TEST_DATASET_URN)
        .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
        .aspectSpec(
            entityRegistry
                .getEntitySpec(TEST_DATASET_URN.getEntityType())
                .getAspectSpec(INSTITUTIONAL_MEMORY_ASPECT_NAME))
        .recordTemplate(memory)
        .previousSystemAspect(previousAspect(previous))
        .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.PATCH))
        .build();
  }

  @Nullable
  private static SystemAspect previousAspect(@Nullable RecordTemplate aspect) {
    if (aspect == null) {
      return null;
    }
    SystemAspect previous = mock(SystemAspect.class);
    when(previous.getRecordTemplate()).thenReturn(aspect);
    return previous;
  }

  private static InstitutionalMemory institutionalMemory(String... urls) {
    InstitutionalMemoryMetadataArray elements = new InstitutionalMemoryMetadataArray();
    for (String url : urls) {
      InstitutionalMemoryMetadata element = new InstitutionalMemoryMetadata();
      element.setUrl(new Url(url));
      element.setDescription("docs");
      elements.add(element);
    }
    return new InstitutionalMemory().setElements(elements);
  }

  /** A patch to another field is not rejected for a stored picture link it left unchanged. */
  @Test
  public void testUnchangedStoredPictureLinkNotRecheckedOnPatchedResult() {
    Url internal = new Url("https://169.254.169.254/latest/meta-data/");
    SystemAspect previous = mock(SystemAspect.class);
    when(previous.getRecordTemplate())
        .thenReturn(new CorpUserEditableInfo().setPictureLink(internal));
    TestMCP patched =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(TEST_USER_URN)
            .entitySpec(entityRegistry.getEntitySpec(TEST_USER_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(TEST_USER_URN.getEntityType())
                    .getAspectSpec(CORP_USER_EDITABLE_INFO_ASPECT_NAME))
            .recordTemplate(new CorpUserEditableInfo().setPictureLink(internal).setSlack("handle"))
            .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.PATCH))
            .previousSystemAspect(previous)
            .build();

    assertEquals(
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.<ChangeMCP>of(patched), mockRetrieverContext)
            .count(),
        0);
  }
}
