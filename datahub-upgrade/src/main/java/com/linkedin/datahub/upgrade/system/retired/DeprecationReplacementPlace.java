package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DEPRECATION_ASPECT_NAME;

import com.linkedin.metadata.entity.AspectDao;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Removes a urn of a retired entity type from a deprecation's {@code replacement}. The field is
 * optional, so the cleanup unsets it and the rest of the deprecation stays.
 *
 * <p>{@code replacement} isn't indexed, and a deprecation that is no longer in effect may still
 * name one, so a search on {@code deprecated} doesn't find them all: every stored {@code
 * deprecation} of every entity type with the aspect is scanned for the type's urns, and each one's
 * stored aspect then decides.
 */
public class DeprecationReplacementPlace extends StoredAspectPlace {

  static final String ID = "deprecationReplacements";

  static final Map<String, Map<String, String>> REPLACEMENT_FIELDS =
      Map.of(
          DEPRECATION_ASPECT_NAME,
          Map.of("/replacement", DEPRECATION_ASPECT_NAME + ".replacement"));

  public DeprecationReplacementPlace(@Nonnull final AspectDao aspectDao) {
    super(aspectDao, REPLACEMENT_FIELDS);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    for (String entityName : entityNamesWith(run, DEPRECATION_ASPECT_NAME)) {
      run.renewLock();
      StoredAspectScan.forEachPage(
          run, aspectDao, entityName, DEPRECATION_ASPECT_NAME, RetiredPaging.PAGE_SIZE, consumer);
    }
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("deprecation", "/replacement"));
  }
}
