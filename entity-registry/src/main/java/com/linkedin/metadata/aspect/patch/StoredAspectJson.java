package com.linkedin.metadata.aspect.patch;

import jakarta.json.Json;
import jakarta.json.JsonReader;
import jakarta.json.JsonReaderFactory;
import java.io.StringReader;
import java.util.Map;
import javax.annotation.Nonnull;

/**
 * Reads aspect JSON that DataHub produced itself (a stored aspect, or an in-memory record
 * serialized for patching), as opposed to JSON taken from a request.
 *
 * <p>Parsson limits how many characters one document may take to parse (15,000,000 by default).
 * That limit protects request parsing, but stored aspects such as large upstream lineage can be
 * bigger than it. This JSON was already accepted and parsed when the aspect was written, so these
 * readers use no limit. Keep using {@link Json#createReader} with the default limit for JSON that
 * comes from a caller.
 */
public final class StoredAspectJson {

  /** {@code org.eclipse.parsson.api.JsonConfig.MAX_PARSING_LIMIT}. */
  static final String MAX_PARSING_LIMIT = "org.eclipse.parsson.maxParsingLimit";

  private static final JsonReaderFactory READER_FACTORY =
      Json.createReaderFactory(Map.of(MAX_PARSING_LIMIT, Integer.MAX_VALUE));

  private StoredAspectJson() {}

  /** Returns a reader for aspect JSON that DataHub produced itself. */
  @Nonnull
  public static JsonReader createReader(@Nonnull String json) {
    return READER_FACTORY.createReader(new StringReader(json));
  }
}
