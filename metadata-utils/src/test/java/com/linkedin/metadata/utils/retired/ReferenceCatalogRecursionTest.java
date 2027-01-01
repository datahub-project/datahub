package com.linkedin.metadata.utils.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/** No aspect contains itself today, so this uses a made-up one. */
public class ReferenceCatalogRecursionTest {

  private static final String NODE_SCHEMA =
      "{\"type\":\"record\",\"name\":\"Node\",\"namespace\":\"test\",\"fields\":["
          + "{\"name\":\"owner\",\"type\":{\"type\":\"typeref\",\"name\":\"NodeUrn\",\"ref\":\"string\"}},"
          + "{\"name\":\"children\",\"type\":{\"type\":\"array\",\"items\":\"Node\"},\"optional\":true}]}";

  /** A repeated record whose field holds entity type names, not urns. */
  private static final String TYPE_NODE_SCHEMA =
      "{\"type\":\"record\",\"name\":\"TypeNode\",\"namespace\":\"test\",\"fields\":["
          + "{\"name\":\"entityType\",\"type\":\"string\",\"optional\":true},"
          + "{\"name\":\"children\",\"type\":{\"type\":\"array\",\"items\":\"TypeNode\"},\"optional\":true}]}";

  private EntityRegistry entityRegistry;

  @BeforeClass
  public void setUp() {
    entityRegistry = registryOf(NODE_SCHEMA);
  }

  private static EntityRegistry registryOf(final String schema) {
    final AspectSpec aspectSpec = mock(AspectSpec.class);
    when(aspectSpec.getName()).thenReturn("node");
    when(aspectSpec.getPegasusSchema())
        .thenReturn((RecordDataSchema) DataTemplateUtil.parseSchema(schema));
    when(aspectSpec.getRelationshipFieldSpecMap()).thenReturn(Map.of());
    when(aspectSpec.getSearchableFieldSpecMap()).thenReturn(Map.of());
    final EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getAspectSpecs()).thenReturn(Map.of("node", aspectSpec));
    when(registry.getEntitySpecs()).thenReturn(Map.of());
    return registry;
  }

  @Test
  public void scanLeavesARowWhereTheRecordRepeats() {
    final List<ReferenceField> fields = ReferenceFieldScanner.scan(entityRegistry);
    assertEquals(
        fields.stream().map(ReferenceField::path).toList(), List.of("/children/*/**", "/owner"));
    assertEquals(fields.get(0).shape(), FieldShape.LIST);
    assertEquals(fields.get(0).kind(), ReferenceKind.URN);
    assertEquals(fields.get(1).shape(), FieldShape.REQUIRED);
  }

  /** A type name below the cut is still read as one, so the row takes the repeated field's kind. */
  @Test
  public void cutRowKeepsATypeNameFieldsKind() {
    final List<ReferenceField> fields = ReferenceFieldScanner.scan(registryOf(TYPE_NODE_SCHEMA));
    assertEquals(
        fields.stream().map(ReferenceField::path).toList(),
        List.of("/children/*/**", "/entityType"));
    assertEquals(fields.get(0).kind(), ReferenceKind.TYPE_NAME);
    assertEquals(fields.get(1).kind(), ReferenceKind.TYPE_NAME);
  }

  @Test
  public void pathsBelowTheCutTakeItsRule() {
    final ReferenceCatalog catalog =
        ReferenceCatalog.build(
            entityRegistry,
            List.of(
                row("/children/*/**", FieldShape.LIST, ReferenceRule.STOP),
                row("/owner", FieldShape.REQUIRED, ReferenceRule.CASCADE)));
    assertEquals(catalog.rule("node", "/owner"), ReferenceRule.CASCADE);
    assertEquals(catalog.rule("node", "/children/*/owner"), ReferenceRule.STOP);
    assertEquals(catalog.rule("node", "/children/*/children/*/owner"), ReferenceRule.STOP);
    assertEquals(catalog.rule("node", "/other"), ReferenceRule.UNCLASSIFIED);
    assertEquals(catalog.rule("other", "/children/*/owner"), ReferenceRule.UNCLASSIFIED);
    assertEquals(catalog.fieldsOf("node").size(), 2);
    assertTrue(catalog.fieldsOf("other").isEmpty());
  }

  private static ReferenceField row(
      final String path, final FieldShape shape, final ReferenceRule rule) {
    return new ReferenceField(
        "node", path, ReferenceKind.URN, Set.of("*"), shape, ReferenceLookup.SCAN, rule, null);
  }
}
