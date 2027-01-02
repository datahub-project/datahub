package com.linkedin.metadata.utils;

import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import java.util.List;

/**
 * Tombstones for tests of writes that name a retired entity type or aspect. A test returns {@link
 * #TOMBSTONE} from its registry's {@code getRetiredNames()}, for example with a Mockito spy:
 *
 * <pre>{@code
 * EntityRegistry registry = spy(realRegistry);
 * doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
 * }</pre>
 */
public final class RetiredNamesForTests {

  /** A retired entity type. No test registry registers it. */
  public static final String RETIRED_ENTITY_TYPE = "oldThing";

  public static final String RETIRED_ENTITY_URN = "urn:li:oldThing:retired-1";

  /** The entity type {@link #RETIRED_ASPECT} was retired from. */
  public static final String RETIRED_ASPECT_ENTITY_TYPE = "dataset";

  /** An aspect retired from datasets. It is still registered on charts, where it keeps working. */
  public static final String RETIRED_ASPECT = "chartInfo";

  public static final String DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,retired_names.table,PROD)";

  public static final String CHART_URN = "urn:li:chart:(looker,retired_names_chart)";

  public static final RetiredNames TOMBSTONE =
      RetiredNames.of(
          new Retired(
              List.of(new RetiredEntity(RETIRED_ENTITY_TYPE, false)),
              List.of(new RetiredAspect(RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT, null, null))),
          TombstoneOrigin.CORE);

  private RetiredNamesForTests() {}
}
