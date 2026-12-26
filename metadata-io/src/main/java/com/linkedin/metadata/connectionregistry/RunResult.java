package com.linkedin.metadata.connectionregistry;

import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What a reported run did to the claims.
 *
 * @param claims one outcome per claim the run presented, in the order it sent them; a claim the
 *     caller may not update is listed here as UNAUTHORIZED, not again below
 * @param released claims the pipeline no longer presents, taken off them
 * @param retired claims no pipeline presents any more
 * @param failed releases that could not be written, with the reason
 * @param unauthorized releases the caller may not make
 * @param notReleased why nothing was released, when the run's claim set could not be trusted
 */
public record RunResult(
    @Nonnull List<ClaimOutcome> claims,
    @Nonnull List<ClaimRelease> released,
    @Nonnull List<ClaimRelease> retired,
    @Nonnull List<ClaimRelease> failed,
    @Nonnull List<ClaimRelease> unauthorized,
    @Nullable String notReleased) {}
