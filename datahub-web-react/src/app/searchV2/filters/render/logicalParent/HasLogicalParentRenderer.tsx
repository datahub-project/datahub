import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import i18next from 'i18next';
import React from 'react';

import { FilterRenderer } from '@app/searchV2/filters/render/FilterRenderer';
import { HasLogicalParentFilter } from '@app/searchV2/filters/render/logicalParent/HasLogicalParentFilter';
import { FilterRenderProps } from '@app/searchV2/filters/render/types';
import { HAS_LOGICAL_PARENT_FILTER_NAME } from '@app/searchV2/utils/constants';
import { AppConfigWithoutPolicyPrivileges } from '@src/appConfigContext';

/** Physical assets linked to a logical model. Hidden unless SHOW_LOGICAL_MODEL_FILTER is on. */
export class HasLogicalParentRenderer implements FilterRenderer {
    field = HAS_LOGICAL_PARENT_FILTER_NAME;

    get name() {
        return i18next.t('search:filters.logicalModel.title');
    }

    canBeRendered = (config?: AppConfigWithoutPolicyPrivileges) => {
        return !!config?.featureFlags?.showLogicalModelFilter;
    };

    render = (props: FilterRenderProps) => {
        if (!this.canBeRendered(props.config)) {
            return <></>;
        }
        return <HasLogicalParentFilter {...props} />;
    };

    icon = () => <TreeStructure size={14} />;

    valueLabel = (value: string) => {
        if (value === 'true') {
            return <>{i18next.t('search:filters.logicalModel.linkedLabel')}</>;
        }
        return <>{i18next.t('search:filters.logicalModel.notLinkedLabel')}</>;
    };
}
