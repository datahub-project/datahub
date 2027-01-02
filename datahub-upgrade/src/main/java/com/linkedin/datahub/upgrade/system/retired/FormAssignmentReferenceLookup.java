package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DYNAMIC_FORM_ASSIGNMENT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.FORM_ENTITY_NAME;

import com.linkedin.form.DynamicFormAssignment;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.utils.retired.ReferenceFix;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Finds the forms whose dynamic assignment filter names a retired entity type, or a search field of
 * a retired aspect. The filter decides which assets a form is assigned to.
 *
 * <p>A form prompt holds no entity type: its type is the kind of prompt, such as {@code DOMAIN},
 * and the urns its parameters allow are relationship fields, which the graph-edge lookup covers.
 */
public class FormAssignmentReferenceLookup
    extends StoredFilterReferenceLookup<DynamicFormAssignment> implements AdminDeletesInUi {

  static final String ID = "forms";

  public FormAssignmentReferenceLookup(@Nonnull final AspectDao aspectDao) {
    super(
        aspectDao,
        FORM_ENTITY_NAME,
        DYNAMIC_FORM_ASSIGNMENT_ASPECT_NAME,
        DynamicFormAssignment.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "forms: dynamic assignment filters";
  }

  /** Yes: the filter is a search filter, so it can name a retired aspect's search field. */
  @Override
  public boolean looksUpAspects() {
    return true;
  }

  @Nonnull
  @Override
  List<String> placesNaming(
      @Nonnull final DynamicFormAssignment aspect,
      @Nonnull final StoredFilterMatching.Target target) {
    final List<String> places = new ArrayList<>();
    StoredFilterMatching.addFilterPlaces(
        places, DYNAMIC_FORM_ASSIGNMENT_ASPECT_NAME + ".filter", aspect.getFilter(), target);
    return places;
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("dynamicFormAssignment", "/filter"));
  }

  @Override
  @Nonnull
  public ReferenceFix fix() {
    return ReferenceFix.FORMS;
  }
}
