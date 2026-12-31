package com.linkedin.datahub.upgrade.config;

import static org.testng.Assert.assertEquals;

import com.linkedin.metadata.spring.YamlPropertySourceFactory;
import java.io.IOException;
import java.util.Map;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertySourcesPropertyResolver;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.EncodedResource;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Each file's own default, and that the environment variable overrides both. */
public class EbeanTimeoutDefaultsTest {

  @DataProvider(name = "socketTimeouts")
  public Object[][] socketTimeouts() {
    return new Object[][] {
      {"application.yaml", Map.of(), "0"},
      {"application-upgrade.yaml", Map.of(), "3600"},
      {"application.yaml", Map.of("EBEAN_SOCKET_TIMEOUT_SECONDS", "42"), "42"},
      {"application-upgrade.yaml", Map.of("EBEAN_SOCKET_TIMEOUT_SECONDS", "0"), "0"},
    };
  }

  @Test(dataProvider = "socketTimeouts")
  public void socketTimeoutDefault(String file, Map<String, Object> env, String expected)
      throws IOException {
    MutablePropertySources sources = new MutablePropertySources();
    sources.addLast(new MapPropertySource("env", env));
    sources.addLast(
        new YamlPropertySourceFactory()
            .createPropertySource(null, new EncodedResource(new ClassPathResource(file))));

    assertEquals(
        new PropertySourcesPropertyResolver(sources).getProperty("ebean.socketTimeoutSeconds"),
        expected);
  }
}
