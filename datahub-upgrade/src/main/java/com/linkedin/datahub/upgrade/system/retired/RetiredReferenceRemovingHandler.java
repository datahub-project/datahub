package com.linkedin.datahub.upgrade.system.retired;

/**
 * A handler that removes the references other entities hold to the type and saves the referrers it
 * couldn't remove as pending ({@link RetiredTombstoneRun#setPending}). The handlers after it delete
 * the type's own data, such as the graph edges the next run's lookups would find those referrers
 * by, so in a deleting run {@link DeleteRetiredEntitiesStep} saves the tombstone's record right
 * after it, and fails the tombstone if that save fails while referrers are pending.
 */
public interface RetiredReferenceRemovingHandler extends RetiredTombstoneHandler {}
