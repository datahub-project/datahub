package com.linkedin.gms.factory.common;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import io.ebean.datasource.DataSourceConfig;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class EbeanPoolDefaultsTest {

  @DataProvider(name = "driverUnits")
  public Object[][] driverUnits() {
    return new Object[][] {
      {"jdbc:mysql://localhost:3306/datahub?useSSL=true", "10000", "3600000"},
      {"jdbc:mariadb://localhost:3306/datahub", "10000", "3600000"},
      {"jdbc:aws-wrapper:mysql://localhost:3306/datahub", "10000", "3600000"},
      {"jdbc:aws-wrapper:postgresql://localhost:5432/datahub", "10000", "3600000"},
      {"jdbc:postgresql://localhost:5432/datahub", "10", "3600"},
    };
  }

  @Test(dataProvider = "driverUnits")
  public void timeoutsUseTheUnitTheDriverExpects(String url, String connect, String socket) {
    DataSourceConfig config = new DataSourceConfig().setUrl(url);

    EbeanPoolDefaults.applyDriverTimeouts(config, 10, 3600);

    assertEquals(
        config.getCustomProperties(), Map.of("connectTimeout", connect, "socketTimeout", socket));
  }

  @Test
  public void h2IsNotChanged() {
    DataSourceConfig config = new DataSourceConfig().setUrl("jdbc:h2:mem:test;MODE=MySQL");

    EbeanPoolDefaults.applyDriverTimeouts(config, 10, 3600);

    assertNull(config.getCustomProperties());
  }

  @Test
  public void zeroSetsNothing() {
    DataSourceConfig config = new DataSourceConfig().setUrl("jdbc:mysql://localhost:3306/datahub");

    EbeanPoolDefaults.applyDriverTimeouts(config, 0, 0);

    assertNull(config.getCustomProperties());
  }

  @Test
  public void jdbcUrlValueWins() {
    DataSourceConfig config =
        new DataSourceConfig()
            .setUrl("jdbc:mysql://localhost:3306/datahub?useSSL=true&socketTimeout=5000");

    EbeanPoolDefaults.applyDriverTimeouts(config, 10, 3600);

    assertEquals(config.getCustomProperties(), Map.of("connectTimeout", "10000"));
  }

  @Test
  public void existingDriverPropertiesAreKept() {
    DataSourceConfig config =
        new DataSourceConfig().setUrl("jdbc:postgresql://localhost:5432/datahub");
    config.setCustomProperties(new HashMap<>(Map.of("wrapperPlugins", "iam")));

    EbeanPoolDefaults.applyDriverTimeouts(config, 10, 0);

    assertEquals(
        config.getCustomProperties(), Map.of("wrapperPlugins", "iam", "connectTimeout", "10"));
  }
}
