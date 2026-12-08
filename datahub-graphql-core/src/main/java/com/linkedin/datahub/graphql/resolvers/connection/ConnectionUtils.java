package com.linkedin.datahub.graphql.resolvers.connection;

import com.datahub.authorization.AuthUtil;
import com.google.common.collect.ImmutableSet;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.authorization.PoliciesConfig;
import java.util.Set;
import javax.annotation.Nonnull;

/** Utilities for working with DataHub Connections. */
public class ConnectionUtils {

  /** Aspects {@code ConnectionMapper} needs to build a connection; it returns null without them. */
  public static final Set<String> MAPPED_CONNECTION_ASPECTS =
      ImmutableSet.of(
          Constants.DATAHUB_CONNECTION_DETAILS_ASPECT_NAME,
          Constants.DATA_PLATFORM_INSTANCE_ASPECT_NAME);

  /**
   * Returns true if the user is able to read and or write connection between DataHub and external
   * platforms.
   */
  public static boolean canManageConnections(@Nonnull QueryContext context) {
    return AuthUtil.isAuthorized(
        context.getOperationContext(), PoliciesConfig.MANAGE_CONNECTIONS_PRIVILEGE);
  }

  private ConnectionUtils() {}
}
