package com.linkedin.metadata.systemmetadata;

import com.linkedin.common.urn.Urn;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * One page of a {@link SystemMetadataScrollRequest}.
 *
 * @param recordCount records on this page, including any whose URN could not be read. Zero means
 *     the scan is finished.
 * @param urns distinct, readable URNs of this page's records
 * @param nextScrollId token for the next page, or null when no further page can be requested. A
 *     store may return a token after the last page; the next request then returns an empty page.
 *     The token is opaque and owned by the store: callers pass it back verbatim as {@link
 *     SystemMetadataScrollRequest#scrollId()}. Consistency checks hand it to their clients as the
 *     batch's scroll id, and route scroll ids that a check claims ({@code
 *     ConsistencyCheck.ownsScrollId}) to that check instead of the store, so a token must not start
 *     with a check-reserved prefix such as {@code spidx:} ({@code
 *     StructuredPropertyIndexMismatchCheck.INDEX_SCROLL_PREFIX}).
 */
public record SystemMetadataScrollResult(
    int recordCount, @Nonnull Set<Urn> urns, @Nullable String nextScrollId) {}
