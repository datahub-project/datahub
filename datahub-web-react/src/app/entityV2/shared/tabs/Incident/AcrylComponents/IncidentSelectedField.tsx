import { Check } from '@phosphor-icons/react/dist/csr/Check';
import { Warning } from '@phosphor-icons/react/dist/csr/Warning';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { useTheme } from 'styled-components';

import { SelectFormItem, SelectWrapper } from '@app/entityV2/shared/tabs/Incident/AcrylComponents/styledComponents';
import { INCIDENT_OPTION_LABEL_MAPPING } from '@app/entityV2/shared/tabs/Incident/constant';
import { IncidentConstant } from '@app/entityV2/shared/tabs/Incident/types';
import { FormInstance, SimpleSelect } from '@src/alchemy-components';
import { IconLabel } from '@src/alchemy-components/components/IconLabel';
import { IconType } from '@src/alchemy-components/components/IconLabel/types';
import { IncidentPriorityLabel } from '@src/alchemy-components/components/IncidentPriorityLabel';
import { IncidentStagePill } from '@src/alchemy-components/components/IncidentStagePill';
import { getCapitalizeWord } from '@src/alchemy-components/components/IncidentStagePill/utils';
import { NestedSelectOption } from '@src/alchemy-components/components/Select/Nested/types';
import { IncidentState } from '@src/types.generated';

interface IncidentSelectFieldProps {
    incidentLabelMap: {
        key: string;
        label: string;
        name: string;
        fieldName: string;
    };
    options: Array<any>;
    onUpdate?: (value: string) => void;
    form: FormInstance;
    handleValuesChange: (values: any) => void;
    showClear?: boolean;
    width?: string;
    customStyle?: React.CSSProperties;
    isDisabled?: boolean;
    value?: string;
}

export const IncidentSelectField = ({
    incidentLabelMap,
    options,
    onUpdate,
    form,
    handleValuesChange,
    showClear = true,
    width,
    customStyle,
    isDisabled,
    value,
}: IncidentSelectFieldProps) => {
    const theme = useTheme();
    const { t } = useTranslation('entity.profile.incident');

    const IncidentStates = {
        [IncidentState.Active]: {
            label: IncidentState.Active,
            icon: <Warning color={theme.colors.iconError} width={17} height={15} />,
        },
        [IncidentState.Resolved]: {
            label: IncidentState.Resolved,
            icon: <Check color={theme.colors.iconSuccess} width={17} height={15} />,
        },
    };
    const { label, name, key } = incidentLabelMap;
    const placeholderByKey: Record<string, string> = {
        [INCIDENT_OPTION_LABEL_MAPPING.category.key]: t('field.categoryPlaceholder'),
        [INCIDENT_OPTION_LABEL_MAPPING.priority.key]: t('field.priorityPlaceholder'),
        [INCIDENT_OPTION_LABEL_MAPPING.stage.key]: t('field.stagePlaceholder'),
        [INCIDENT_OPTION_LABEL_MAPPING.state.key]: t('field.statePlaceholder'),
    };
    const requiredMessageByKey: Record<string, string> = {
        [INCIDENT_OPTION_LABEL_MAPPING.category.key]: t('field.categoryRequired'),
        [INCIDENT_OPTION_LABEL_MAPPING.priority.key]: t('field.priorityRequired'),
        [INCIDENT_OPTION_LABEL_MAPPING.stage.key]: t('field.stageRequired'),
        [INCIDENT_OPTION_LABEL_MAPPING.state.key]: t('field.stateRequired'),
    };
    const placeholder = placeholderByKey[key];
    const requiredMessage = requiredMessageByKey[key];
    const isRequiredField = key === IncidentConstant.CATEGORY;
    const renderOption = (option: NestedSelectOption) => {
        switch (key) {
            case INCIDENT_OPTION_LABEL_MAPPING.category.key:
                return option.label;
            case INCIDENT_OPTION_LABEL_MAPPING.state.key:
                return (
                    <IconLabel
                        name={getCapitalizeWord(IncidentStates[option.value]?.label)}
                        icon={IncidentStates[option.value]?.icon}
                        type={IconType.ICON}
                    />
                );
            case INCIDENT_OPTION_LABEL_MAPPING.priority.key:
                return (
                    <IncidentPriorityLabel
                        style={{
                            width: '22px',
                            justifyContent: 'center',
                        }}
                        priority={option.value}
                        title={option.label}
                    />
                );
            case INCIDENT_OPTION_LABEL_MAPPING.stage.key:
                return <IncidentStagePill stage={option.value} />;
            default:
                return null;
        }
    };

    const renderSelectedValue = (selectedOption: NestedSelectOption) => {
        if (!selectedOption) {
            return null;
        }
        switch (key) {
            case INCIDENT_OPTION_LABEL_MAPPING.category.key:
                return selectedOption?.label;
            case INCIDENT_OPTION_LABEL_MAPPING.state.key:
                return (
                    <IconLabel
                        name={getCapitalizeWord(IncidentStates[selectedOption?.value]?.label)}
                        icon={IncidentStates[selectedOption?.value]?.icon}
                        type={IconType.ICON}
                    />
                );
            case INCIDENT_OPTION_LABEL_MAPPING.priority.key:
                return (
                    <IncidentPriorityLabel
                        style={{
                            width: 'auto',
                        }}
                        priority={selectedOption?.value}
                        title={selectedOption?.label}
                    />
                );
            case INCIDENT_OPTION_LABEL_MAPPING.stage.key:
                return <IncidentStagePill stage={selectedOption?.value} />;
            default:
                return null;
        }
    };

    return (
        <SelectFormItem
            label={label}
            name={name}
            rules={[{ required: isRequiredField, message: requiredMessage }]}
            // The required mark was never shown for these selects; the rule still validates.
            required={false}
            initialValue={value}
            customStyle={customStyle}
        >
            <SelectWrapper style={{ width: width ?? '50%' }}>
                <SimpleSelect
                    options={options}
                    values={value ? [value] : []}
                    onUpdate={(selectedValues: string[]) => {
                        onUpdate?.(selectedValues[0]);
                        form.setFieldsValue({ ...form.getFieldsValue(), [name]: selectedValues[0] });
                        handleValuesChange(form.getFieldsValue());
                    }}
                    placeholder={placeholder}
                    size="md"
                    showClear={showClear}
                    width={10}
                    renderCustomOptionText={renderOption}
                    renderCustomSelectedValue={renderSelectedValue}
                    selectLabelProps={{ variant: 'custom' }}
                    position="start"
                    optionListTestId={`${key?.toLocaleLowerCase()}-options-list`}
                    data-testid={`${key?.toLocaleLowerCase()}-select-input-type`}
                    isDisabled={isDisabled}
                />
            </SelectWrapper>
        </SelectFormItem>
    );
};
