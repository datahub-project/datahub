package com.linkedin.metadata.aspect.patch;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import jakarta.json.Json;
import jakarta.json.JsonException;
import jakarta.json.JsonObject;
import jakarta.json.JsonReader;
import java.io.StringReader;
import org.testng.annotations.Test;

public class StoredAspectJsonTest {

  /** One character more than parsson's default limit of 15,000,000. */
  private static final int OVER_DEFAULT_LIMIT = 15_000_001;

  private static String largeDocument() {
    return "{\"value\":\"" + "a".repeat(OVER_DEFAULT_LIMIT) + "\"}";
  }

  @Test
  public void testDefaultReaderRejectsLargeDocument() {
    // Guards the premise of StoredAspectJson: if this stops failing, the default limit changed.
    String json = largeDocument();
    assertThrows(
        JsonException.class,
        () -> {
          try (JsonReader reader = Json.createReader(new StringReader(json))) {
            reader.readObject();
          }
        });
  }

  @Test
  public void testStoredAspectReaderParsesLargeDocument() {
    try (JsonReader reader = StoredAspectJson.createReader(largeDocument())) {
      JsonObject object = reader.readObject();
      assertEquals(object.getString("value").length(), OVER_DEFAULT_LIMIT);
    }
  }
}
