import i18next from 'i18next';
import React from 'react';

import { FilterRenderer } from '@app/searchV2/filters/render/FilterRenderer';
import { DeprecationFilter } from '@app/searchV2/filters/render/deprecation/DeprecationFilter';
import { FilterRenderProps } from '@app/searchV2/filters/render/types';

import DeprecatedIcon from '@images/deprecated-status.svg?react';

export class DeprecationRenderer implements FilterRenderer {
    field = 'deprecated';

    render = (props: FilterRenderProps) => <DeprecationFilter {...props} icon={this.icon()} />;

    icon = () => <DeprecatedIcon />;

    valueLabel = (value: string) => {
        if (value === 'true') {
            return <>{i18next.t('search:filters.deprecation.isDeprecatedOption')}</>;
        }
        return <>{i18next.t('search:filters.deprecation.isNotDeprecatedLabel')}</>;
    };
}
