import { EditableText, OverflowText, toast } from '@components';
import React, { useContext, useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled, { css } from 'styled-components/macro';

import { useDomainsContext } from '@app/domainV2/DomainsContext';
import { useEntityData, useRefetch } from '@app/entityV2/shared/EntityContext';
import { useGlossaryEntityData } from '@app/entityV2/shared/GlossaryEntityContext';
import { getParentNodeToUpdate, updateGlossarySidebar } from '@app/glossaryV2/utils';
import CompactContext from '@app/sharedV2/CompactContext';
import EntitySidebarContext from '@app/sharedV2/EntitySidebarContext';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';
import usePrevious from '@app/sharedV2/usePrevious';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { useEmbeddedProfileLinkProps } from '@src/app/sharedV2/useEmbeddedProfileLinkProps';

import { useUpdateNameMutation } from '@graphql/mutations.generated';
import { DataHubPageModuleType, EntityType } from '@types';

const titleStyles = css<{ $showEntityLink?: boolean }>`
    font-weight: 700;
    color: ${(p) => p.theme.colors.textBrand};
    line-height: normal;
    min-width: 0;
    max-width: 100%;

    ${(props) =>
        props.$showEntityLink &&
        css`
            :hover {
                color: ${props.theme.colors.textHover};
            }
        `}
`;

const EntityTitle = styled(OverflowText)<{ $showEntityLink?: boolean }>`
    ${titleStyles}
    white-space: nowrap;
`;

const EditableEntityTitle = styled(EditableText)<{ $showEntityLink?: boolean }>`
    ${titleStyles}
    white-space: nowrap;
`;

interface Props {
    isNameEditable?: boolean;
}

function EntityName(props: Props) {
    const { t } = useTranslation('entity.shared.containers');
    const { isNameEditable } = props;
    const { isClosed: isSidebarClosed } = useContext(EntitySidebarContext);
    const refetch = useRefetch();
    const entityRegistry = useEntityRegistry();
    const { isInGlossaryContext, urnsToUpdate, setUrnsToUpdate } = useGlossaryEntityData();
    const { setUpdatedDomain } = useDomainsContext();
    const { urn, entityType, entityData } = useEntityData();
    const entityName = entityData ? entityRegistry.getDisplayName(entityType, entityData) : '';
    const [updatedName, setUpdatedName] = useState(entityName);
    const [isEditing, setIsEditing] = useState(false);
    const { reloadByKeyType } = useReloadableContext();

    const isCompact = React.useContext(CompactContext);
    const showEntityLink = isCompact && entityType !== EntityType.Query;

    useEffect(() => {
        setUpdatedName(entityName);
    }, [entityName]);

    const [updateName, { loading: isMutatingName }] = useUpdateNameMutation();

    const handleStartEditing = () => {
        setIsEditing(true);
    };

    const handleChangeName = (name: string) => {
        if (name === entityName) {
            setIsEditing(false);
            return;
        }
        setUpdatedName(name);
        updateName({ variables: { input: { name, urn } } })
            .then(() => {
                setIsEditing(false);
                toast.success(t('entityName.updateSuccess'), { duration: 2 });
                refetch();
                if (isInGlossaryContext) {
                    const parentNodeToUpdate = getParentNodeToUpdate(entityData, entityType);
                    updateGlossarySidebar([parentNodeToUpdate], urnsToUpdate, setUrnsToUpdate);
                }
                if (setUpdatedDomain !== undefined) {
                    const updatedDomain = {
                        urn,
                        type: EntityType.Domain,
                        id: urn,
                        properties: {
                            name,
                        },
                    };
                    setUpdatedDomain(updatedDomain);
                }
                // Reload modules as name of some asset could be changed in them
                reloadByKeyType(
                    [
                        getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.AssetCollection),
                        getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.OwnedAssets),
                        getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.Assets),
                        getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.ChildHierarchy),
                        getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.Domains),
                    ],
                    3000,
                );
                if (entityType === EntityType.GlossaryTerm) {
                    reloadByKeyType(
                        [getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.RelatedTerms)],
                        3000,
                    );
                }
                if (entityType === EntityType.DataProduct) {
                    reloadByKeyType(
                        [getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.DataProducts)],
                        3000,
                    );
                }
            })
            .catch((e: unknown) => {
                if (e instanceof Error) {
                    toast.error(t('entityName.updateFailed', { message: e.message || '' }), { duration: 3 });
                }
            });
    };

    // The following handles bug where sidebar opening causes ellipses and closing it doesn't show full name again
    const [key, setKey] = useState(0);

    const previousIsSidebarClosed = usePrevious(isSidebarClosed);
    useEffect(() => {
        if (isSidebarClosed !== previousIsSidebarClosed) {
            // timeout to wait for sidebar to fully re-open
            setTimeout(() => {
                setKey((prev) => prev + 1);
            }, 200);
        }
    }, [isSidebarClosed, previousIsSidebarClosed]);

    const Title = isNameEditable ? (
        <EditableEntityTitle
            value={updatedName}
            onChange={handleChangeName}
            onStartEdit={handleStartEditing}
            onCancel={() => setIsEditing(false)}
            editing={isEditing || undefined}
            disabled={isMutatingName}
            ellipsis
            $showEntityLink={showEntityLink}
            key={`${updatedName}-${key}`}
            dataTestId="entity-name-editable"
        />
    ) : (
        <span data-testid="entity-name-display">
            <EntityTitle text={entityName} $showEntityLink={showEntityLink} key={`${entityName}-${key}`} />
        </span>
    );

    // have entity link open new tab if in the chrome extension
    const linkProps = useEmbeddedProfileLinkProps();

    return showEntityLink ? (
        <Link to={`${entityRegistry.getEntityUrl(entityType, urn)}/`} {...linkProps}>
            {Title}
        </Link>
    ) : (
        Title
    );
}

export default EntityName;
