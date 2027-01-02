package com.linkedin.datahub.upgrade.system.retired;

/** The page size the retired-entity cleanup reads and writes in. */
final class RetiredPaging {

  /** Records, graph edges, aspects or pending referrers read or handed out at once. */
  static final int PAGE_SIZE = 500;

  private RetiredPaging() {}
}
