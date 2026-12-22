import { ShieldCheck } from '@phosphor-icons/react/dist/csr/ShieldCheck';
import i18next from 'i18next';
import * as React from 'react';

import { Entity, IconStyleType } from '@app/entityV2/Entity';
import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';
import { TYPE_ICON_CLASS_NAME } from '@src/app/sharedV2/constants';
import { Assertion, EntityType } from '@src/types.generated';

/**
 * Definition of the DataHub Assertion entity. Assertions are viewed from the Quality tab of the asset they
 * check, not from a page of their own; registering the type gives it a name and icon where entity types
 * are listed, such as the "Applies to" options of a structured property.
 */
export class AssertionEntity implements Entity<Assertion> {
    type: EntityType = EntityType.Assertion;

    icon = (fontSize?: number, styleType?: IconStyleType, color?: string) => {
        return (
            <ShieldCheck
                className={TYPE_ICON_CLASS_NAME}
                size={fontSize || 14}
                color={color || 'currentColor'}
                weight={styleType === IconStyleType.HIGHLIGHT ? 'fill' : 'regular'}
            />
        );
    };

    isSearchEnabled = () => false;

    isBrowseEnabled = () => false;

    isLineageEnabled = () => false;

    getGraphName = () => 'assertion';

    getPathName = () => 'assertions';

    getEntityName = () => i18next.t('entity.types:assertion.name');

    getCollectionName = () => i18next.t('entity.types:assertion.namePlural');

    renderProfile = () => <span>{i18next.t('entity.types:assertion.notImplemented')}</span>;

    getSidebarSections = () => [];

    getSidebarTabs = () => [];

    getOverridePropertiesFromEntity = () => {};

    renderPreview = () => {
        return <span>{i18next.t('entity.types:assertion.notImplemented')}</span>;
    };

    renderSearch = () => {
        return <span>{i18next.t('entity.types:assertion.notImplemented')}</span>;
    };

    displayName = () => {
        return i18next.t('entity.types:assertion.name');
    };

    getGenericEntityProperties = (data: Assertion) => {
        return getDataForEntityType({
            data,
            entityType: this.type,
        });
    };

    supportedCapabilities = () => {
        return new Set([]);
    };
}
