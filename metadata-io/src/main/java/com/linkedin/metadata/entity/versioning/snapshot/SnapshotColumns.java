package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;

import com.google.common.collect.Iterables;
import com.linkedin.common.SnapshotProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.schema.SchemaField;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Everything about columns, the one special case of snapshot copying. A dataset's columns are
 * separate schemaField entities whose URNs embed the dataset's URN, so a snapshot copies the ones
 * that have schemaField metadata to copy (see {@link #read}), under the same field path (a v1 alias
 * stays a v1 alias), and a reference to a column is a reference into its dataset. Generic snapshot
 * code calls this class wherever it meets a column.
 */
final class SnapshotColumns {

  /** Columns read per batch, so a schema with many fields is refused without reading them all. */
  private static final int READ_CHUNK = 1000;

  private SnapshotColumns() {}

  /**
   * The schemaField entity spec, which column copies are written and read with.
   *
   * @param support gives the entity registry
   */
  @Nonnull
  static EntitySpec spec(@Nonnull VersionSnapshotSupport support) {
    return support.entitySpecByName(SCHEMA_FIELD_ENTITY_NAME);
  }

  /**
   * The live columns HEAD's schemaMetadata names, as schemaField URNs. A v2 field path (nested
   * schemas, {@code [version=2.0].[type=...]...}) also names its v1 alias, the plain dotted path
   * that lineage and some writers use, so metadata stored on either URN is found. For a v1 path the
   * alias is the path itself.
   *
   * @param liveUrn HEAD
   * @param liveEntity HEAD's copied aspects
   * @return the columns; empty when HEAD has no schemaMetadata
   */
  @Nonnull
  static Set<Urn> namedBy(@Nonnull Urn liveUrn, @Nonnull EntityResponse liveEntity) {
    final EnvelopedAspect schema = liveEntity.getAspects().get(SCHEMA_METADATA_ASPECT_NAME);
    final Object fields = schema == null ? null : schema.getValue().data().get("fields");
    if (!(fields instanceof DataList list)) {
      return Set.of();
    }
    final Set<Urn> urns = new HashSet<>();
    for (Object field : list) {
      if (field instanceof DataMap map && map.getString("fieldPath") != null) {
        final SchemaField schemaField = new SchemaField(map);
        urns.add(SchemaFieldUtils.generateSchemaFieldUrn(liveUrn, schemaField.getFieldPath()));
        urns.add(
            SchemaFieldUtils.generateSchemaFieldUrn(
                liveUrn, SchemaFieldUtils.downgradeFieldPath(schemaField)));
      }
    }
    return urns;
  }

  /**
   * Reads the copyable aspects of each column and keeps the columns that have at least one. A
   * column with no schemaField entity, or only aspects a snapshot never copies (the key, {@code
   * status}), has no metadata to keep, so the snapshot gets no copy of it; its {@code
   * schemaMetadata} still lists the field. Columns are read in chunks, and reading stops once more
   * than {@code maxColumns} have metadata, since the caller then refuses the snapshot.
   *
   * @param entityService reads the columns
   * @param primary context reading primary storage
   * @param columns the live columns {@code schemaMetadata} names
   * @param aspectNames the schemaField aspects to copy
   * @param maxColumns the most columns a snapshot may copy
   * @return the columns to copy, with their copyable aspects; more than {@code maxColumns} only
   *     when the snapshot would copy too many
   */
  @Nonnull
  static Map<Urn, EntityResponse> read(
      @Nonnull EntityService<?> entityService,
      @Nonnull OperationContext primary,
      @Nonnull Set<Urn> columns,
      @Nonnull Set<String> aspectNames,
      final int maxColumns) {
    final Map<Urn, EntityResponse> result = new HashMap<>();
    for (List<Urn> chunk : Iterables.partition(columns, READ_CHUNK)) {
      final Map<Urn, EntityResponse> found;
      try {
        found =
            entityService.getEntitiesV2(
                primary, SCHEMA_FIELD_ENTITY_NAME, new HashSet<>(chunk), aspectNames, false);
      } catch (URISyntaxException e) {
        throw new IllegalStateException(e);
      }
      found.forEach(
          (column, response) -> {
            if (columns.contains(column) && hasCopyableAspect(response, aspectNames)) {
              result.put(column, response);
            }
          });
      if (result.size() > maxColumns) {
        break;
      }
    }
    return result;
  }

  private static boolean hasCopyableAspect(
      @Nonnull EntityResponse response, @Nonnull Set<String> aspectNames) {
    return response.getAspects().keySet().stream().anyMatch(aspectNames::contains);
  }

  /**
   * The column copy of {@code liveColumn} under a snapshot: the live column's field path, already
   * encoded in its URN, under the snapshot's URN.
   *
   * @param snapshotUrn the snapshot (or any version of the dataset)
   * @param liveColumn a schemaField URN of HEAD
   */
  @Nonnull
  static Urn copyUrn(@Nonnull Urn snapshotUrn, @Nonnull Urn liveColumn) {
    final String fieldPath =
        SchemaFieldUtils.parseSchemaFieldUrn(liveColumn)
            .map(Pair::getSecond)
            .orElseThrow(() -> new IllegalArgumentException(liveColumn + " is not a column"));
    return SchemaFieldUtils.generateSchemaFieldUrn(snapshotUrn, fieldPath);
  }

  /**
   * The flags every column copy gets: a snapshot, never latest (so the existing "latest only"
   * search clause hides it), and the live column it was copied from.
   *
   * @param liveColumn the live column
   */
  @Nonnull
  static SnapshotProperties flags(@Nonnull Urn liveColumn) {
    return new SnapshotProperties().setIsLatest(false).setIsSnapshot(true).setHead(liveColumn);
  }

  /**
   * The entity a column reference points into: its dataset. Null when {@code urn} is not a column.
   *
   * @param urn any referenced URN
   */
  @Nullable
  static Urn parentOf(@Nonnull Urn urn) {
    return SchemaFieldUtils.parseSchemaFieldUrn(urn).map(Pair::getFirst).orElse(null);
  }
}
