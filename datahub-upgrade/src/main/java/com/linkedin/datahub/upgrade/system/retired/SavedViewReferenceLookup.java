package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.CORP_USER_ENTITY_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_SETTINGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATAHUB_VIEW_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATAHUB_VIEW_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_SETTINGS_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_SETTINGS_URN;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.identity.CorpUserSettings;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.utils.retired.ReferenceFix;
import com.linkedin.settings.global.GlobalSettingsInfo;
import com.linkedin.settings.global.McpServerConfig;
import com.linkedin.view.DataHubViewDefinition;
import com.linkedin.view.DataHubViewInfo;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Finds the saved views whose entity types or filter name a retired entity type, or whose filter
 * names a search field of a retired aspect. A view's types and filter decide what a search through
 * it returns, and an empty type list there means every type.
 *
 * <p>A view also scopes what uses it, so for each sampled view the record names its users under
 * {@code savedViews.sample.<i>.usedBy}, as {@code <urn> <aspect>.<field>} entries separated by
 * {@code "; "}, and counts them under {@code savedViews.sample.<i>.usedByCount}. The users are the
 * global default view, MCP servers and users' default views. They are read as stored too, and only
 * when a view was found. A user's record that can't be read is counted under {@code
 * savedViews.usedByFailed}; it doesn't fail the tombstone, since the view already stops it.
 */
@Slf4j
public class SavedViewReferenceLookup extends StoredFilterReferenceLookup<DataHubViewInfo>
    implements AdminDeletesInUi {

  static final String ID = "savedViews";

  private static final String DEFINITION = DATAHUB_VIEW_INFO_ASPECT_NAME + ".definition";
  private static final String USED_BY = "usedBy";
  private static final String USED_BY_COUNT = "usedByCount";
  private static final String USED_BY_FAILED = "usedByFailed";

  /** Most users of one view kept in memory; the record cuts the list shorter still. */
  private static final int MAX_USERS_LISTED = 20;

  public SavedViewReferenceLookup(@Nonnull final AspectDao aspectDao) {
    super(
        aspectDao, DATAHUB_VIEW_ENTITY_NAME, DATAHUB_VIEW_INFO_ASPECT_NAME, DataHubViewInfo.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "saved views: entity types and filters";
  }

  /** Yes: the filter is a search filter, so it can name a retired aspect's search field. */
  @Override
  public boolean looksUpAspects() {
    return true;
  }

  /** Finds the views, then records what uses each sampled one. */
  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final RetiredReferenceFindings findings = super.find(run);
    if (findings.samples().isEmpty()) {
      return findings;
    }
    final Set<String> views = new LinkedHashSet<>();
    findings.samples().forEach(sample -> views.add(sample.urn()));
    final ViewUsers users = findUsers(run, views);
    for (int i = 0; i < findings.samples().size(); i++) {
      final String view = findings.samples().get(i).urn();
      final List<String> usedBy = users.byView.get(view);
      if (usedBy != null) {
        run.report(
            RetiredRecordKeys.detail(ID, "sample." + i + "." + USED_BY),
            RetiredRecordKeys.cut(String.join("; ", usedBy)));
        run.report(
            RetiredRecordKeys.detail(ID, "sample." + i + "." + USED_BY_COUNT),
            String.valueOf(users.countByView.get(view)));
      }
    }
    if (users.failed > 0) {
      run.report(RetiredRecordKeys.detail(ID, USED_BY_FAILED), String.valueOf(users.failed));
    }
    return findings;
  }

  @Nonnull
  @Override
  List<String> placesNaming(
      @Nonnull final DataHubViewInfo aspect, @Nonnull final StoredFilterMatching.Target target) {
    final List<String> places = new ArrayList<>();
    final DataHubViewDefinition definition = aspect.getDefinition();
    StoredFilterMatching.addPlace(
        places,
        DEFINITION + ".entityTypes",
        StoredFilterMatching.namesOf(definition.getEntityTypes(), target));
    StoredFilterMatching.addFilterPlaces(
        places,
        DEFINITION + ".filter",
        definition.getFilter(),
        StoredFilterMatching.scopedTo(target, definition.getEntityTypes()));
    return places;
  }

  /** What uses each of {@code views}, in a fixed order: settings, then users. */
  @Nonnull
  private ViewUsers findUsers(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Set<String> views) {
    final ViewUsers users = new ViewUsers(views);
    readGlobalSettings(run, users);
    scan(
        run,
        users,
        CORP_USER_ENTITY_NAME,
        CORP_USER_SETTINGS_ASPECT_NAME,
        CorpUserSettings.class,
        settings ->
            settings.hasViews()
                ? viewUrn(settings.getViews().getDefaultView(), "views.defaultView")
                : null);
    return users;
  }

  /** The global default view and the MCP servers' views. */
  private void readGlobalSettings(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final ViewUsers users) {
    final String urn = GLOBAL_SETTINGS_URN.toString();
    final EntityAspect row;
    final GlobalSettingsInfo settings;
    try {
      row = aspectDao.getAspect(run.getOpContext(), urn, GLOBAL_SETTINGS_INFO_ASPECT_NAME, 0);
      if (row == null) {
        return;
      }
      settings = RecordUtils.toRecordTemplate(GlobalSettingsInfo.class, row.getMetadata());
      if (settings.hasViews()) {
        users.add(
            settings.getViews().getDefaultView(),
            urn,
            GLOBAL_SETTINGS_INFO_ASPECT_NAME + ".views.defaultView");
      }
      if (settings.hasMcpSettings()) {
        int i = 0;
        for (McpServerConfig server : settings.getMcpSettings().getServers()) {
          users.add(
              server.getViewUrn(),
              urn,
              GLOBAL_SETTINGS_INFO_ASPECT_NAME
                  + ".mcpSettings.servers["
                  + (server.hasSlug() ? server.getSlug() : String.valueOf(i))
                  + "].viewUrn");
          i++;
        }
        if (settings.getMcpSettings().hasDefaultMcpServerOverrides()) {
          users.add(
              settings.getMcpSettings().getDefaultMcpServerOverrides().getViewUrn(),
              urn,
              GLOBAL_SETTINGS_INFO_ASPECT_NAME + ".mcpSettings.defaultMcpServerOverrides.viewUrn");
        }
      }
    } catch (RuntimeException e) {
      log.warn("Couldn't read {} while looking for what uses a view", urn, e);
      users.failed++;
    }
  }

  /**
   * Reads every {@code aspectName} of {@code entityName} and adds each one whose view, as {@code
   * viewOf} gives it with its field, is one of the found views.
   */
  private <T extends RecordTemplate> void scan(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final ViewUsers users,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nonnull final Class<T> aspectClass,
      @Nonnull final Function<T, ViewField> viewOf) {
    run.renewLock();
    long read = 0;
    try (Stream<EntityAspect> rows = aspectDao.streamAspects(entityName, aspectName)) {
      final Iterator<EntityAspect> iterator = rows.iterator();
      while (iterator.hasNext()) {
        final EntityAspect row = iterator.next();
        if (++read % RENEW_LOCK_EVERY == 0) {
          run.renewLock();
        }
        final ViewField view;
        try {
          view = viewOf.apply(RecordUtils.toRecordTemplate(aspectClass, row.getMetadata()));
        } catch (RuntimeException e) {
          log.warn(
              "Couldn't read {} {} while looking for what uses a view",
              aspectName,
              row.getUrn(),
              e);
          users.failed++;
          continue;
        }
        if (view != null) {
          users.add(view.urn(), row.getUrn(), aspectName + "." + view.field());
        }
      }
    } catch (RetiredEntitiesLockLostException e) {
      throw e;
    } catch (RuntimeException e) {
      // The views found already stop the tombstone; a failed read here must not hide them by
      // failing the whole lookup.
      log.warn("Couldn't read every {} while looking for what uses a view", aspectName, e);
      users.failed++;
    }
  }

  @Nullable
  private static ViewField viewUrn(@Nullable final Urn urn, @Nonnull final String field) {
    return urn == null ? null : new ViewField(urn, field);
  }

  private record ViewField(@Nonnull Urn urn, @Nonnull String field) {}

  /** The users found so far of each found view. */
  private static final class ViewUsers {
    private final Set<String> views;
    private final Map<String, List<String>> byView = new HashMap<>();
    private final Map<String, Long> countByView = new HashMap<>();
    private long failed;

    private ViewUsers(@Nonnull final Set<String> views) {
      this.views = views;
    }

    private void add(
        @Nullable final Urn view, @Nonnull final String user, @Nonnull final String field) {
      if (view == null || !views.contains(view.toString())) {
        return;
      }
      final String key = view.toString();
      countByView.merge(key, 1L, Long::sum);
      final List<String> users = byView.computeIfAbsent(key, k -> new ArrayList<>());
      // A view many users chose as their default would otherwise fill memory with entries the
      // record cuts off anyway; the count keeps the total.
      if (users.size() < MAX_USERS_LISTED) {
        users.add(user + " " + field);
      }
    }
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("dataHubViewInfo", "/definition"));
  }

  @Override
  @Nonnull
  public ReferenceFix fix() {
    return ReferenceFix.VIEWS;
  }
}
