package com.linkedin.metadata.service;

/**
 * What one {@link DeleteKind} needs beyond the entity and its versions. Each kind names the type it
 * takes ({@link DeleteKind#argsType()}), so {@link HardDeleteRequest} holds no field that only some
 * kinds use.
 */
public sealed interface KindSpecificArgs permits TimeseriesArgs, VersionSetArgs {}
