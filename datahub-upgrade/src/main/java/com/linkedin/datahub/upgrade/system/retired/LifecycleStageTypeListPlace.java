package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.entity.AspectDao;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Removes a retired entity type's name from the {@code entityTypes} of lifecycle stage types, the
 * types a stage can be applied to. The list may be left empty, which means the stage applies to no
 * type. The field stays: without it the stage would apply to every type.
 */
public class LifecycleStageTypeListPlace extends TypeListPlace<LifecycleStageTypeInfo> {

  static final String ID = "lifecycleStageTypes";
  static final String ENTITY_NAME = "lifecycleStageType";
  static final String ASPECT_NAME = "lifecycleStageTypeInfo";
  static final String ENTITY_TYPES_FIELD = ASPECT_NAME + ".entityTypes";

  public LifecycleStageTypeListPlace(@Nonnull final AspectDao aspectDao) {
    super(
        ID,
        "lifecycle stage types' entityTypes",
        aspectDao,
        ENTITY_NAME,
        ASPECT_NAME,
        LifecycleStageTypeInfo.class,
        Set.of());
  }

  @Nonnull
  @Override
  protected List<Hit> hits(@Nonnull final DataMap data, @Nonnull final String entityType) {
    final DataList entityTypes = list(data, "entityTypes");
    return anyNaming(entityTypes, entityType)
        ? List.of(new Hit(ENTITY_TYPES_FIELD, "/entityTypes", entityTypes, null))
        : List.of();
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("lifecycleStageTypeInfo", "/entityTypes"));
  }
}
