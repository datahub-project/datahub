package com.linkedin.metadata.entity.versioning.validation;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSetPropertiesValidatorTest {

  private static final Urn TEST_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(123456,dataset)");

  private SearchRetriever mockSearchRetriever;
  private MockAspectRetriever mockAspectRetriever;
  private GraphRetriever mockGraphRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setup() {
    mockSearchRetriever = Mockito.mock(SearchRetriever.class);
    mockGraphRetriever = Mockito.mock(GraphRetriever.class);

    Map<Urn, List<RecordTemplate>> emptyData = new HashMap<>();
    mockAspectRetriever = new MockAspectRetriever(emptyData);

    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .aspectRetriever(mockAspectRetriever)
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();
  }

  @Test
  public void testValidUpsertWithNoExistingProperties() {
    // Create version set properties
    VersionSetProperties properties =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    // Test validation with no existing properties
    Stream<AspectValidationException> validationResult =
        VersionSetPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_VERSION_SET_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    // Assert no validation exceptions
    Assert.assertTrue(validationResult.findAny().isEmpty());
  }

  @Test
  public void testValidUpsertWithSameVersioningScheme() {
    // Create existing properties with semantic versioning
    VersionSetProperties existingProperties =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    // Set up mock retriever with existing properties
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(TEST_VERSION_SET_URN, Collections.singletonList(existingProperties));
    mockAspectRetriever = new MockAspectRetriever(data);

    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .aspectRetriever(mockAspectRetriever)
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();

    // Create new properties with same versioning scheme
    VersionSetProperties newProperties =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    // Test validation
    Stream<AspectValidationException> validationResult =
        VersionSetPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_VERSION_SET_URN, newProperties, new TestEntityRegistry()),
            retrieverContext);

    // Assert no validation exceptions
    Assert.assertTrue(validationResult.findAny().isEmpty());
  }

  @Test
  public void testInvalidUpsertWithDifferentVersioningScheme() {
    // Create existing properties with semantic versioning
    VersionSetProperties existingProperties =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    // Set up mock retriever with existing properties
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(TEST_VERSION_SET_URN, Collections.singletonList(existingProperties));
    mockAspectRetriever = new MockAspectRetriever(data);

    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .aspectRetriever(mockAspectRetriever)
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();

    // Create new properties with different versioning scheme
    VersionSetProperties newProperties =
        new VersionSetProperties().setVersioningScheme(VersioningScheme.$UNKNOWN);

    // Test validation
    Stream<AspectValidationException> validationResult =
        VersionSetPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_VERSION_SET_URN, newProperties, new TestEntityRegistry()),
            retrieverContext);

    // Assert validation exception exists
    AspectValidationException exception = validationResult.findAny().get();
    Assert.assertNotNull(exception);
    Assert.assertTrue(exception.getMessage().contains("Versioning Scheme cannot change"));
    Assert.assertTrue(
        exception.getMessage().contains("Expected Scheme: ALPHANUMERIC_GENERATED_BY_DATAHUB"));
    Assert.assertTrue(exception.getMessage().contains("Provided Scheme: $UNKNOWN"));
  }

  private static final Urn HEAD_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");

  private void storeSet(VersionSetProperties stored) {
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(TEST_VERSION_SET_URN, Collections.singletonList(stored));
    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .aspectRetriever(new MockAspectRetriever(data))
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();
  }

  private Stream<AspectValidationException> validate(
      OperationFingerprint ctx, VersionSetProperties proposed) {
    return VersionSetPropertiesValidator.validatePropertiesUpserts(
        ctx,
        TestMCP.ofOneUpsertItem(TEST_VERSION_SET_URN, proposed, new TestEntityRegistry()),
        retrieverContext);
  }

  @Test
  public void testClientCannotSetHeadOnExistingSet() {
    storeSet(
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB));

    VersionSetProperties proposed =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(HEAD_URN);

    Assert.assertTrue(validate(OperationFingerprint.EMPTY, proposed).findAny().isPresent());
  }

  @Test
  public void testClientCannotDropServerFieldsOfSnapshotSet() {
    storeSet(
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(HEAD_URN)
            .setUrnKeyField("name")
            .setLastServerLabel(3L));

    // A full UPSERT that omits the server fields would wipe HEAD.
    VersionSetProperties proposed =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);

    Assert.assertTrue(validate(OperationFingerprint.EMPTY, proposed).findAny().isPresent());
  }

  @Test
  public void testClientMayResendStoredServerFields() {
    VersionSetProperties stored =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(HEAD_URN)
            .setUrnKeyField("name")
            .setLastServerLabel(3L);
    storeSet(stored);

    Assert.assertTrue(validate(OperationFingerprint.EMPTY, stored).findAny().isEmpty());
  }

  @Test
  public void testSnapshotWriterMaySetServerFields() {
    storeSet(
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB));
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    VersionSetProperties proposed =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(HEAD_URN)
            .setLastServerLabel(1L);

    Assert.assertTrue(validate(exempt, proposed).findAny().isEmpty());
  }
}
