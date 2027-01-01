package com.linkedin.datahub.upgrade.system;

/**
 * A non-blocking upgrade that must run after every other non-blocking upgrade. Bean order can't
 * guarantee that, because unordered beans keep registration order, so {@link SystemUpdate} moves
 * these to the end.
 */
public interface LastNonBlockingSystemUpgrade extends NonBlockingSystemUpgrade {}
