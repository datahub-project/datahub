package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATAHUB_PAGE_MODULE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME;

import com.linkedin.metadata.entity.AspectDao;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Removes the urns of a retired entity type from the asset lists of home page modules: an asset
 * collection's and a hierarchy view's {@code assetUrns}. The urn goes and the list may be left
 * empty, which shows fewer assets.
 *
 * <p>No index holds the lists, so every stored module is scanned; a deployment has few.
 */
public class PageModuleAssetPlace extends StoredAspectPlace {

  static final String ID = "pageModuleAssets";

  static final Map<String, Map<String, String>> ASSET_FIELDS = assetFields();

  public PageModuleAssetPlace(@Nonnull final AspectDao aspectDao) {
    super(aspectDao, ASSET_FIELDS);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    StoredAspectScan.forEachPage(
        run,
        aspectDao,
        DATAHUB_PAGE_MODULE_ENTITY_NAME,
        DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME,
        RetiredPaging.PAGE_SIZE,
        consumer);
  }

  @Nonnull
  private static Map<String, Map<String, String>> assetFields() {
    final Map<String, String> fields = new LinkedHashMap<>();
    fields.put(
        "/params/assetCollectionParams/assetUrns/*",
        DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME + ".params.assetCollectionParams.assetUrns");
    fields.put(
        "/params/hierarchyViewParams/assetUrns/*",
        DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME + ".params.hierarchyViewParams.assetUrns");
    return Map.of(DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME, Collections.unmodifiableMap(fields));
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(
        CoveredField.field(
            "dataHubPageModuleProperties", "/params/assetCollectionParams/assetUrns"),
        CoveredField.field("dataHubPageModuleProperties", "/params/hierarchyViewParams/assetUrns"));
  }
}
