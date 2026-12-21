import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { getAssertionsSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/acrylUtils';
import { ContractStructuredPropertiesSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/ContractStructuredPropertiesSummary';
import { DataContractEmptyState } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/DataContractEmptyState';
import { DataContractSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/DataContractSummary';
import { DataQualityContractSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/DataQualityContractSummary';
import { FreshnessContractSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/FreshnessContractSummary';
import { SchemaContractSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/SchemaContractSummary';
import { DataContractBuilderModal } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/builder/DataContractBuilderModal';
import { createBuilderState } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/builder/utils';

import { useGetDatasetContractQuery } from '@graphql/contract.generated';
import { DataContract, DataContractState } from '@types';

const Container = styled.div`
    display: flex;
`;

const LeftColumn = styled.div`
    width: 50%;
`;

const RightColumn = styled.div`
    width: 50%;
`;

/**
 * Component used for rendering the Data Contract Tab on the Assertions parent tab.
 */
export const DataContractTab = () => {
    const { urn, entityData, loading } = useEntityData();
    const { t } = useTranslation('entity.profile.validations');
    // Privileges are unknown while the entity loads, so don't show "no permission" yet. Save still checks it.
    const canEditContract = loading || !!entityData?.privileges?.canEditDataContract;
    const noPermissionMessage = canEditContract ? undefined : t('contractBuilder.noEditPermission');

    const { data, refetch } = useGetDatasetContractQuery({
        variables: {
            urn,
        },
    });
    const [showContractBuilder, setShowContractBuilder] = useState(false);

    const contract = data?.dataset?.contract;
    const schemaContracts = data?.dataset?.contract?.properties?.schema || [];
    const freshnessContracts = data?.dataset?.contract?.properties?.freshness || [];
    const dataQualityContracts = data?.dataset?.contract?.properties?.dataQuality || [];
    const schemaAssertions = schemaContracts.map((c) => c.assertion);
    const freshnessAssertions = freshnessContracts.map((c) => c.assertion);
    const dataQualityAssertions = dataQualityContracts.map((c) => c.assertion);
    const assertionsSummary = getAssertionsSummary([
        ...schemaAssertions,
        ...freshnessAssertions,
        ...dataQualityAssertions,
    ] as any);
    const contractState = data?.dataset?.contract?.status?.state || DataContractState.Active;
    const hasFreshnessContract = freshnessContracts && freshnessContracts?.length;
    const hasSchemaContract = schemaContracts && schemaContracts?.length;
    const hasDataQualityContract = dataQualityContracts && dataQualityContracts?.length;
    const hasStructuredProperties =
        contract?.structuredProperties && (contract?.structuredProperties?.properties?.length || 0) > 0;
    const showLeftColumn = hasFreshnessContract || hasSchemaContract || undefined;

    const onContractUpdate = () => {
        if (contract) {
            // Contract exists, just refetch.
            refetch();
        } else {
            // no contract yet, wait for indxing,
            setTimeout(() => refetch(), 3000);
        }
        setShowContractBuilder(false);
    };

    return (
        <>
            {data?.dataset?.contract ? (
                <>
                    <DataContractSummary
                        state={contractState}
                        summary={assertionsSummary}
                        showContractBuilder={() => setShowContractBuilder(true)}
                        editDisabled={!canEditContract}
                        editDisabledMessage={noPermissionMessage}
                    />
                    <Container>
                        {showLeftColumn && (
                            <LeftColumn>
                                {(hasFreshnessContract && (
                                    <FreshnessContractSummary
                                        contracts={freshnessContracts as any}
                                        showAction={false}
                                    />
                                )) ||
                                    undefined}
                                {(hasSchemaContract && (
                                    <SchemaContractSummary contracts={schemaContracts as any} showAction={false} />
                                )) ||
                                    undefined}
                            </LeftColumn>
                        )}
                        <RightColumn>
                            {hasStructuredProperties && contract && (
                                <ContractStructuredPropertiesSummary
                                    contract={contract as DataContract}
                                    refetch={refetch}
                                />
                            )}
                            {hasDataQualityContract ? (
                                <DataQualityContractSummary
                                    contracts={dataQualityContracts as any}
                                    showAction={false}
                                />
                            ) : undefined}
                        </RightColumn>
                    </Container>
                </>
            ) : (
                <DataContractEmptyState
                    showContractBuilder={() => setShowContractBuilder(true)}
                    disabledMessage={noPermissionMessage}
                />
            )}
            {showContractBuilder && (
                <DataContractBuilderModal
                    initialState={createBuilderState(contract as DataContract | undefined)}
                    entityUrn={urn}
                    onCancel={() => setShowContractBuilder(false)}
                    onSubmit={onContractUpdate}
                />
            )}
        </>
    );
};
