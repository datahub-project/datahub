package com.linkedin.util;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.FabricType;
import com.linkedin.data.template.DataTemplateUtil;
import org.testng.annotations.Test;

public class FabricTypeNameCoercerTest {

  static {
    // Generated records register the coercer when they load; these are the calls their setters
    // and getters make.
    new FabricTypeNameCoercer();
  }

  @Test
  public void testCustomValueReadsAsUnknownAndCannotBeWrittenBack() {
    FabricType read = DataTemplateUtil.coerceCustomOutput("MY_ENV", FabricType.class);
    assertSame(read, FabricType.$UNKNOWN);

    // Writing the $UNKNOWN view back would replace the stored custom env, so it is refused.
    assertThrows(
        ClassCastException.class, () -> DataTemplateUtil.coerceCustomInput(read, FabricType.class));
  }

  @Test
  public void testBuiltInRoundTrips() {
    assertEquals(DataTemplateUtil.coerceCustomInput(FabricType.PROD, FabricType.class), "PROD");
    assertSame(DataTemplateUtil.coerceCustomOutput("PROD", FabricType.class), FabricType.PROD);
  }
}
