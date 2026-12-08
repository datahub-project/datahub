package datahub.client.v2.entity;

import com.linkedin.common.Edge;
import com.linkedin.common.EdgeArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Training and downstream jobs of an ML model or model group. Ingestion writes them to the
 * deprecated URN lists and the UI writes them as edges, so reads merge both lists and removals
 * clear both.
 */
final class MLModelJobs {

  private MLModelJobs() {}

  /** All job URNs from both lists, without duplicates, or null when neither list is set. */
  @Nullable
  static List<String> merge(@Nullable UrnArray urns, @Nullable EdgeArray edges) {
    if (urns == null && edges == null) {
      return null;
    }
    final Set<String> jobs = new LinkedHashSet<>();
    if (urns != null) {
      urns.forEach(urn -> jobs.add(urn.toString()));
    }
    if (edges != null) {
      edges.forEach(edge -> jobs.add(edge.getDestinationUrn().toString()));
    }
    return new ArrayList<>(jobs);
  }

  static boolean contains(@Nullable UrnArray urns, @Nullable EdgeArray edges, @Nonnull Urn job) {
    return (urns != null && urns.contains(job))
        || (edges != null && edges.stream().map(Edge::getDestinationUrn).anyMatch(job::equals));
  }

  /** Removes the job from both lists, in place, and returns whether either list changed. */
  static boolean remove(@Nullable UrnArray urns, @Nullable EdgeArray edges, @Nonnull Urn job) {
    boolean removed = urns != null && urns.removeIf(job::equals);
    return (edges != null && edges.removeIf(edge -> job.equals(edge.getDestinationUrn())))
        || removed;
  }

  /** Drops edges to jobs outside {@code jobs}, in place, so a replaced job list stays replaced. */
  static void retainEdges(@Nullable EdgeArray edges, @Nonnull Collection<Urn> jobs) {
    if (edges != null) {
      edges.removeIf(edge -> !jobs.contains(edge.getDestinationUrn()));
    }
  }
}
