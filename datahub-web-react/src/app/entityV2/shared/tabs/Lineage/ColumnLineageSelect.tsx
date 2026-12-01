import { Button, SimpleSelect, Tooltip } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import * as React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { useHistory, useLocation } from 'react-router';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { useGetEntityWithSchema } from '@app/entityV2/shared/tabs/Dataset/Schema/useGetEntitySchema';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';
import updateQueryParams from '@app/sharedV2/updateQueryParams';

interface Props {
    selectedColumn?: string;
    isColumnLevelLineage: boolean;
    setSelectedColumn: (column: any) => void;
    setIsColumnLevelLineage: (isShowing: boolean) => void;
}

export default function ColumnsLineageSelect({
    selectedColumn,
    isColumnLevelLineage,
    setSelectedColumn,
    setIsColumnLevelLineage,
}: Props) {
    const { t } = useTranslation('lineage');
    const { entityData } = useEntityData();
    const location = useLocation();
    const history = useHistory();
    const { entityWithSchema } = useGetEntityWithSchema();

    function selectColumn(column: any) {
        updateQueryParams({ column }, location, history);
        setSelectedColumn(column);
    }

    // Schema fields and input fields can overlap; keep one option per field path
    const columnOptions = React.useMemo(() => {
        const fieldPaths = [
            ...(entityWithSchema?.schemaMetadata?.fields?.map((field) => field.fieldPath) || []),
            ...(entityData?.inputFields?.fields?.map((field) => field?.schemaField?.fieldPath || '') || []),
        ];
        return Array.from(new Set(fieldPaths.filter(Boolean))).map((fieldPath) => ({
            value: fieldPath,
            label: downgradeV2FieldPath(fieldPath) || fieldPath,
        }));
    }, [entityWithSchema, entityData]);

    const columnButtonTooltip = isColumnLevelLineage ? t('columnLineage.hideTooltip') : t('columnLineage.showTooltip');

    return (
        <>
            {isColumnLevelLineage && (
                <SimpleSelect
                    dataTestId="column-selector-dropdown"
                    options={columnOptions}
                    values={selectedColumn ? [selectedColumn] : []}
                    onUpdate={(values) => selectColumn(values[0])}
                    showSearch
                    showClear
                    placeholder={t('columnLineage.selectColumnPlaceholder')}
                    optionDataTestId={(option) => `column-option-${option.label}`}
                    renderCustomOptionText={(option) => (
                        <Tooltip title={option.label} showArrow={false}>
                            <span>{option.label}</span>
                        </Tooltip>
                    )}
                    width="fit-content"
                    minWidth="200px"
                    maxWidth={300}
                />
            )}
            <Tooltip title={columnButtonTooltip} showArrow={false}>
                <Button
                    variant="text"
                    color={isColumnLevelLineage ? 'primary' : 'gray'}
                    size="sm"
                    icon={{ icon: TreeStructure }}
                    onClick={() => setIsColumnLevelLineage(!isColumnLevelLineage)}
                    data-testid="column-lineage-toggle"
                >
                    <Trans i18nKey="lineage:columnLineage.buttonLabel" components={{ b: <b /> }} />
                    <CaretDown size={12} />
                </Button>
            </Tooltip>
        </>
    );
}
