package com.linkedin.gms.factory.common;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class CacheConfigSingleNodeAddressTest {

  @Test
  @SuppressWarnings("unchecked")
  public void singleNodeMemberUsesConfiguredAddress() {
    CacheConfig cacheConfig = new CacheConfig();
    // A loopback name selects single-node mode without a DNS lookup.
    ReflectionTestUtils.setField(cacheConfig, "hazelcastServiceName", "localhost");
    ReflectionTestUtils.setField(cacheConfig, "hazelcastSingleNodeLocalAddress", "127.0.0.1");
    ReflectionTestUtils.setField(cacheConfig, "serializationAllowListClassNames", "");
    ReflectionTestUtils.setField(cacheConfig, "serializationAllowListPackagePrefixes", "");

    HazelcastInstance instance =
        cacheConfig.hazelcastInstance(
            List.of(), List.of(), mock(ObjectProvider.class), mock(ObjectProvider.class));
    try {
      assertEquals(
          instance.getConfig().getProperty(CacheConfig.HAZELCAST_LOCAL_ADDRESS_PROPERTY),
          "127.0.0.1");
      assertEquals(instance.getCluster().getLocalMember().getAddress().getHost(), "127.0.0.1");
    } finally {
      instance.shutdown();
    }
  }

  @Test
  public void configuredAddressIsTrimmed() {
    Config config = new Config();
    CacheConfig.applySingleNodeLocalAddress(config, " 10.0.0.5 ");
    assertEquals(config.getProperty(CacheConfig.HAZELCAST_LOCAL_ADDRESS_PROPERTY), "10.0.0.5");
  }

  @DataProvider
  public Object[][] blankAddresses() {
    return new Object[][] {{null}, {""}, {"  "}};
  }

  @Test(dataProvider = "blankAddresses")
  public void blankAddressKeepsInterfaceScan(String address) {
    Config config = new Config();
    CacheConfig.applySingleNodeLocalAddress(config, address);
    assertNull(config.getProperty(CacheConfig.HAZELCAST_LOCAL_ADDRESS_PROPERTY));
  }
}
