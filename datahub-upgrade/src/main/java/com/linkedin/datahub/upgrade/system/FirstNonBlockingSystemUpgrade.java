package com.linkedin.datahub.upgrade.system;

/**
 * A non-blocking upgrade whose steps must run before every other step of the job, so a later step
 * that fails can't stop them. {@link SystemUpdate} moves these to the start, and the {@code -n}
 * filter of the non-blocking job always keeps them.
 */
public interface FirstNonBlockingSystemUpgrade extends NonBlockingSystemUpgrade {}
