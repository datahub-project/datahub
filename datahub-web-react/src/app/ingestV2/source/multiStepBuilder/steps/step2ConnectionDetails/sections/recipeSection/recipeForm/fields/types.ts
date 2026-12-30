import { RecipeField } from '@app/ingestV2/source/builder/RecipeForm/common';

export interface CommonFieldProps {
    field: RecipeField;
    updateFormValue: (field, value) => void;
    // Sets several fields at once. Repeated `updateFormValue` calls would overwrite each other's recipe changes.
    updateFormValues: (values: Record<string, unknown>) => void;
}
