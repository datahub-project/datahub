package io.datahubproject.openlineage.dataset;

import com.linkedin.common.FabricType;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;

@Builder
@Getter
@Setter
@ToString
@Slf4j
public class PathSpec {
  final String alias;
  final String platform;
  @Builder.Default final Optional<String> env = Optional.empty();
  final List<String> pathSpecList;
  @Builder.Default final Optional<String> platformInstance = Optional.empty();

  /**
   * The configured env as a {@link FabricType}, matched case-insensitively. An unrecognised value
   * is ignored with a warning so the caller falls back to the global env.
   */
  public Optional<FabricType> envAsFabricType() {
    if (env == null || !env.isPresent() || env.get().trim().isEmpty()) {
      return Optional.empty();
    }
    try {
      return Optional.of(FabricType.valueOf(env.get().trim().toUpperCase(Locale.ROOT)));
    } catch (IllegalArgumentException e) {
      log.warn("Invalid env '{}' on path spec '{}'; using the global env.", env.get(), alias);
      return Optional.empty();
    }
  }
}
