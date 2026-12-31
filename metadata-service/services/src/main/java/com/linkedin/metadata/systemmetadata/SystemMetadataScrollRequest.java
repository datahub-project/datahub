package com.linkedin.metadata.systemmetadata;

import com.linkedin.common.urn.Urn;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;

/**
 * Selects system metadata records (one per URN and aspect) for a paged scan, independent of the
 * store. Entity consistency checks use it to discover the entities to check.
 *
 * <p>All conditions are ANDed. A record matches when:
 *
 * <ul>
 *   <li>its URN is of {@code entityType}, and is in {@code urns} when that is non-empty;
 *   <li>its aspect is in {@code aspectNames} when that is non-empty;
 *   <li>its aspect time is within [{@code minAspectTimeMs}, {@code maxAspectTimeMs}] for each bound
 *       that is set. The aspect time is the aspect's last modified time, or its created time when
 *       it was never modified; a record with neither does not match a bounded request;
 *   <li>it is not soft-deleted, unless {@code includeSoftDeleted}.
 * </ul>
 *
 * <p>Pages are ordered by URN, then aspect. {@code scrollId} is null for the first page, and
 * otherwise the {@link SystemMetadataScrollResult#nextScrollId()} of the previous page, passed back
 * verbatim. The token is opaque to callers and owned by the store, which alone encodes and decodes
 * it, and must not start with a prefix a consistency check reserves for its own scroll ids (see
 * {@link SystemMetadataScrollResult#nextScrollId()}). {@code batchSize} is the requested page size;
 * a store may cap it. Counting ignores {@code scrollId} and {@code batchSize}.
 */
@Builder(toBuilder = true)
public record SystemMetadataScrollRequest(
    @Nonnull String entityType,
    @Nullable Set<Urn> urns,
    @Nullable Set<String> aspectNames,
    @Nullable Long minAspectTimeMs,
    @Nullable Long maxAspectTimeMs,
    boolean includeSoftDeleted,
    @Nullable String scrollId,
    int batchSize) {}
