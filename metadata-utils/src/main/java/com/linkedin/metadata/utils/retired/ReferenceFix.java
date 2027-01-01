package com.linkedin.metadata.utils.retired;

import javax.annotation.Nonnull;

/**
 * The page in the DataHub UI where an admin deletes a record that holds a {@link
 * ReferenceRule#STOP} reference. Editing doesn't work there: the editors don't show a retired type,
 * and clearing a type list widens it to every type. So the fix is to delete the record, and create
 * it again without the retired name if it's still needed.
 */
public enum ReferenceFix {
  POLICIES("Settings > Permissions > Policies"),
  VIEWS("Settings > Views"),
  HOME_TEMPLATE("Home > Edit Organization Default"),
  FORMS("Govern > Forms"),
  TESTS("Tests");

  private final String page;

  ReferenceFix(@Nonnull final String page) {
    this.page = page;
  }

  /** Where the page is, for people reading the cleanup report. */
  @Nonnull
  public String page() {
    return page;
  }
}
