package com.linkedin.datahub.graphql.types.corpuser.mappers;

import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.CorpUserStatus;
import com.linkedin.datahub.graphql.types.common.mappers.util.UnknownEnumValues;
import com.linkedin.datahub.graphql.types.mappers.ModelMapper;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

public class CorpUserStatusMapper
    implements ModelMapper<com.linkedin.identity.CorpUserStatus, CorpUserStatus> {

  public static final CorpUserStatusMapper INSTANCE = new CorpUserStatusMapper();

  public static CorpUserStatus map(
      @Nullable QueryContext context,
      @Nonnull final com.linkedin.identity.CorpUserStatus corpUserStatus) {
    return INSTANCE.apply(context, corpUserStatus);
  }

  @Override
  public CorpUserStatus apply(
      @Nullable QueryContext context, @Nonnull final com.linkedin.identity.CorpUserStatus status) {
    // Stored as a free-form string. A value only a newer version defines (read after a rollback)
    // shows as null with enum tolerance on; with it off this fails, as before.
    return UnknownEnumValues.fromStringOrNull(CorpUserStatus.class, status.getStatus());
  }
}
