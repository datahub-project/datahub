package auth;

/**
 * Opt-in escape hatch for running with no authentication mechanism enabled. When enabled (and
 * neither SSO, JAAS, nor native auth is configured), unauthenticated requests are logged in as the
 * default "datahub" admin user. Intended for local development only: anyone who can reach the site
 * becomes root admin. Disabled by default so that a misconfigured deployment fails closed instead
 * of silently granting admin access.
 */
public class FallbackAuthenticationConfigs {

  public static final String FALLBACK_ENABLED_CONFIG_PATH = "auth.fallback.enabled";

  private Boolean isEnabled = false;

  public FallbackAuthenticationConfigs(final com.typesafe.config.Config configs) {
    if (configs.hasPath(FALLBACK_ENABLED_CONFIG_PATH)
        && configs.getBoolean(FALLBACK_ENABLED_CONFIG_PATH)) {
      isEnabled = true;
    }
  }

  public boolean isFallbackEnabled() {
    return isEnabled;
  }
}
