package com.linkedin.metadata.utils;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static org.apache.commons.codec.digest.DigestUtils.sha256Hex;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.util.Pair;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

public class SchemaFieldUtils {
  private static final String FIELD_PATH_V2 = "[version=2.0]";

  private SchemaFieldUtils() {}

  /**
   * Generate schemaFieldUrn from the parent dataset urn from schemaMetadata field
   *
   * @param parentUrn the dataset's urn
   * @param field field from schemaMetadata
   * @return schemaField URN
   */
  public static Urn generateSchemaFieldUrn(Urn parentUrn, SchemaField field) {
    return generateSchemaFieldUrn(parentUrn, field.getFieldPath());
  }

  public static String generateDocumentId(Urn schemaFieldUrn) {
    if (!SCHEMA_FIELD_ENTITY_NAME.equals(schemaFieldUrn.getEntityType())) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid URN, expected entity %s, found %s",
              SCHEMA_FIELD_ENTITY_NAME, schemaFieldUrn.getEntityType()));
    }

    return String.format(
        "urn:li:%s:(%s,%s)",
        SCHEMA_FIELD_ENTITY_NAME,
        sha256Hex(schemaFieldUrn.getEntityKey().get(0)),
        sha256Hex(schemaFieldUrn.getEntityKey().get(1)));
  }

  /**
   * Handles our url encoding for URN characters.
   *
   * @param parentUrn the dataset's urn
   * @param fieldPath field path
   * @return schemaField URN
   */
  public static Urn generateSchemaFieldUrn(
      @Nonnull final Urn parentUrn, @Nonnull final String fieldPath) {
    // we rely on schemaField fieldPaths to be encoded since we do that on the ingestion side
    final String encodedFieldPath =
        fieldPath.replaceAll("\\(", "%28").replaceAll("\\)", "%29").replaceAll(",", "%2C");
    return Urn.createFromTuple(SCHEMA_FIELD_ENTITY_NAME, parentUrn.toString(), encodedFieldPath);
  }

  /**
   * Every schemaField URN a dataset's schemaMetadata names. A v2 field path (nested schemas, {@code
   * [version=2.0].[type=...]...}) also names its v1 alias, the plain dotted path that lineage and
   * some writers use, so metadata stored on either URN is found. For a v1 path the alias is the
   * path itself.
   *
   * @param datasetUrn the dataset
   * @param schemaMetadata the data of its schemaMetadata; fields without a path are ignored
   */
  @Nonnull
  public static Set<Urn> namedSchemaFieldUrns(
      @Nonnull final Urn datasetUrn, @Nonnull final DataMap schemaMetadata) {
    if (!(schemaMetadata.get("fields") instanceof DataList fields)) {
      return Set.of();
    }
    final Set<Urn> urns = new HashSet<>();
    for (Object field : fields) {
      if (field instanceof DataMap map && map.getString("fieldPath") != null) {
        final SchemaField schemaField = new SchemaField(map);
        urns.add(generateSchemaFieldUrn(datasetUrn, schemaField));
        final String v1Path = downgradeFieldPath(schemaField);
        // Empty for an Avro union root, whose path has only [version=...] and [type=...] parts.
        if (!v1Path.isEmpty()) {
          urns.add(generateSchemaFieldUrn(datasetUrn, v1Path));
        }
      }
    }
    return urns;
  }

  /**
   * Produce schemaField URN aliases v1/v2 variants given a schemeField target URN (either v1/v2),
   * the parent dataset URN and the parent dataset's schemaMetadata aspect.
   *
   * @param datasetUrn parent dataset's urn
   * @param schemaMetadata parent dataset's schemaMetadata
   * @param schemaField target schemeField
   * @return all aliases of the given schemaField URN including itself (if it exists within the
   *     schemaMetadata)
   */
  public static Set<Urn> getSchemaFieldAliases(
      @Nonnull Urn datasetUrn,
      @Nonnull SchemaMetadata schemaMetadata,
      @Nonnull SchemaField schemaField) {

    Urn downgradedUrn =
        downgradeSchemaFieldUrn(
            generateSchemaFieldUrn(datasetUrn, downgradeFieldPath(schemaField.getFieldPath())));

    // Find all collisions after v2 -> v1 conversion
    HashSet<Urn> aliases =
        schemaMetadata.getFields().stream()
            .map(
                field ->
                    Pair.of(
                        generateSchemaFieldUrn(
                            datasetUrn, downgradeFieldPath(field.getFieldPath())),
                        generateSchemaFieldUrn(datasetUrn, field.getFieldPath())))
            .filter(pair -> pair.getFirst().equals(downgradedUrn))
            .map(Pair::getSecond)
            .collect(Collectors.toCollection(HashSet::new));

    if (!aliases.isEmpty()) {
      // if v2 -> v1
      aliases.add(downgradedUrn);
    }

    return aliases;
  }

  @VisibleForTesting
  @Nonnull
  static Urn downgradeSchemaFieldUrn(@Nonnull Urn schemaFieldUrn) {
    return generateSchemaFieldUrn(
        UrnUtils.getUrn(schemaFieldUrn.getId()),
        downgradeFieldPath(schemaFieldUrn.getEntityKey().get(1)));
  }

  // https://docs.datahub.com/docs/advanced/field-path-spec-v2/#backward-compatibility
  @Nonnull
  public static String downgradeFieldPath(@Nonnull SchemaField field) {
    return downgradeFieldPath(field.getFieldPath());
  }

  @Nonnull
  private static String downgradeFieldPath(@Nonnull String fieldPath) {
    if (fieldPath.startsWith(FIELD_PATH_V2)) {
      return Arrays.stream(fieldPath.substring(FIELD_PATH_V2.length()).split("[.]"))
          .filter(
              component ->
                  !component.isEmpty() && !(component.startsWith("[") && component.endsWith("]")))
          .collect(Collectors.joining("."));
    }
    return fieldPath;
  }

  /**
   * Parse a schemaField URN into its parent (dataset) URN and field path.
   *
   * @param schemaFieldUrn a schemaField URN
   * @return an Optional of (parent URN, field path), empty if the URN is not a schemaField or
   *     cannot be parsed
   */
  public static Optional<Pair<Urn, String>> parseSchemaFieldUrn(Urn schemaFieldUrn) {
    if (!schemaFieldUrn.getEntityType().equals(SCHEMA_FIELD_ENTITY_NAME)) {
      return Optional.empty();
    }

    try {
      SchemaFieldKey key =
          (SchemaFieldKey)
              EntityKeyUtils.convertUrnToEntityKeyInternal(
                  schemaFieldUrn, SchemaFieldKey.dataSchema());
      return Optional.of(Pair.of(key.getParent(), key.getFieldPath()));
    } catch (Exception e) {
      return Optional.empty();
    }
  }
}
