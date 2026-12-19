package com.linkedin.metadata.connectionregistry;

import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What a reported run did to the claims.
 *
 * @param claims one outcome per claim the run presented, in the order it sent them
 * @param released namespaces of claims the pipeline no longer presents, taken off them
 * @param retired namespaces of claims no pipeline presents any more
 * @param failed claims or releases that could not be written, with the reason
 * @param unauthorized namespaces or connections the caller may not update
 * @param notReleased why nothing was released, when the run's claim set could not be trusted
 */
public record RunResult(
    @Nonnull List<ClaimOutcome> claims,
    @Nonnull List<String> released,
    @Nonnull List<String> retired,
    @Nonnull List<String> failed,
    @Nonnull List<String> unauthorized,
    @Nullable String notReleased) {}
