package com.linkedin.datahub.graphql.types.datatype;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.DataTypeEntity;
import com.linkedin.datahub.graphql.generated.StdDataType;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DataTypeEntityMapperTest {

  // A value type a newer version added: this version has no data type entity for it.
  private static final EntityResponse NO_TYPE_ENTITY =
      new EntityResponse()
          .setUrn(UrnUtils.getUrn("urn:li:dataType:datahub.boolean"))
          .setAspects(new EnvelopedAspectMap());

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testMissingInfoGetsFallbackWhenTolerated() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    DataTypeEntity mapped = DataTypeEntityMapper.map(null, NO_TYPE_ENTITY);

    assertEquals(mapped.getInfo().getType(), StdDataType.OTHER);
    assertEquals(mapped.getInfo().getQualifiedName(), "datahub.boolean");
    assertEquals(mapped.getInfo().getDisplayName(), "datahub.boolean");
  }

  @Test
  public void testMissingInfoStaysNullWhenNotTolerated() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    DataTypeEntity mapped = DataTypeEntityMapper.map(null, NO_TYPE_ENTITY);

    assertNull(mapped.getInfo());
  }

  /** Each kind of tolerance on its own, to check a fallback follows its own switch only. */
  @DataProvider(name = "singleSwitchHandlings")
  public static Object[][] singleSwitchHandlings() {
    return new Object[][] {
      {TolerantHandling.of(true, false, entityType -> true)},
      {TolerantHandling.of(false, true, entityType -> true)},
    };
  }

  @Test(dataProvider = "singleSwitchHandlings")
  public void testMissingInfoFallbackFollowsTheEntityAspectSwitch(UnknownDataHandling handling) {
    UnknownDataHandlingsForTests.use(handling);

    DataTypeEntity mapped = DataTypeEntityMapper.map(null, NO_TYPE_ENTITY);

    if (handling.toleratesUnknownEntityAspect()) {
      assertEquals(mapped.getInfo().getType(), StdDataType.OTHER);
    } else {
      assertNull(mapped.getInfo());
    }
  }
}
