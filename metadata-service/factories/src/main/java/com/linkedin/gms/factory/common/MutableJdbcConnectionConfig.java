package com.linkedin.gms.factory.common;

import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * Mutable view of JDBC connection configuration passed to {@link
 * JdbcConnectionCustomizer#postCustomize}.
 */
public class MutableJdbcConnectionConfig {

  private String driver;
  private String url;
  private final Map<String, String> customProperties;
  private boolean clearPassword;

  public MutableJdbcConnectionConfig(
      String driver,
      String url,
      @Nullable Map<String, String> customProperties,
      boolean clearPassword) {
    this.driver = driver;
    this.url = url;
    this.customProperties =
        customProperties == null ? new LinkedHashMap<>() : new LinkedHashMap<>(customProperties);
    this.clearPassword = clearPassword;
  }

  public String getDriver() {
    return driver;
  }

  public void setDriver(String driver) {
    this.driver = driver;
  }

  public String getUrl() {
    return url;
  }

  public void setUrl(String url) {
    this.url = url;
  }

  public Map<String, String> getCustomProperties() {
    return customProperties;
  }

  public boolean isClearPassword() {
    return clearPassword;
  }

  public void setClearPassword(boolean clearPassword) {
    this.clearPassword = clearPassword;
  }

  public CrossCloudIamUtils.CrossCloudConfig toCrossCloudConfig() {
    return CrossCloudIamUtils.CrossCloudConfig.of(
        driver, url, customProperties.isEmpty() ? null : customProperties, clearPassword);
  }
}
