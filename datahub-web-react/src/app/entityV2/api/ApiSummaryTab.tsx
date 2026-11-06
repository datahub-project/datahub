import { Link, Pill } from '@components';
import { Link as LinkIcon } from '@phosphor-icons/react/dist/csr/Link';
import { Plugs } from '@phosphor-icons/react/dist/csr/Plugs';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import SignatureTab from '@app/entityV2/api/SignatureTab';
import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import {
    SectionContainer,
    SummaryTabHeaderTitle,
    SummaryTabWrapper,
} from '@app/entityV2/shared/summary/HeaderComponents';
import SummaryAboutSection from '@app/entityV2/shared/summary/SummaryAboutSection';
import { safeUrl } from '@app/sharedV2/urlUtils';

import { GetApiQuery } from '@graphql/api.generated';

const FactsStrip = styled.div`
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
`;

const RefRow = styled.div`
    display: flex;
    flex-wrap: wrap;
    gap: 12px;
`;

const RefLink = styled(Link)`
    display: inline-flex;
    align-items: center;
    gap: 6px;
`;

/**
 * The default landing tab for an Api. Leads with the typed signature (the
 * defining artifact of a callable, reused from SignatureTab), a facts strip
 * (subtype, HTTP method + path for REST endpoints, platform), a reference row
 * (external docs), and About.
 */
export const ApiSummaryTab = () => {
    const { t } = useTranslation('entity.types');
    const baseEntity = useBaseEntity<GetApiQuery>();
    const api = baseEntity?.entity?.__typename === 'Api' ? baseEntity.entity : undefined;

    const subType = api?.subTypes?.typeNames?.[0];
    const platformName =
        api?.dataPlatformInstance?.platform?.properties?.displayName || api?.dataPlatformInstance?.platform?.name;
    const externalUrl = api?.properties?.externalUrl;
    const restProps = api?.restProperties;

    return (
        <SummaryTabWrapper>
            <FactsStrip data-testid="api-summary-facts">
                {subType && <Pill label={subType} variant="squareOutline" color="gray" size="sm" clickable={false} />}
                {restProps?.method && (
                    <Pill label={restProps.method} variant="squareOutline" color="gray" size="sm" clickable={false} />
                )}
                {restProps?.path && (
                    <Pill label={restProps.path} variant="squareOutline" color="gray" size="sm" clickable={false} />
                )}
                {platformName && (
                    <Pill label={platformName} variant="squareOutline" color="gray" size="sm" clickable={false} />
                )}
            </FactsStrip>

            <SectionContainer>
                <SummaryTabHeaderTitle icon={<Plugs />} title={t('api.summary.signature')} />
                <SignatureTab />
            </SectionContainer>

            {externalUrl && (
                <SectionContainer>
                    <SummaryTabHeaderTitle icon={<LinkIcon />} title={t('api.summary.reference')} />
                    <RefRow>
                        <RefLink href={safeUrl(externalUrl)} target="_blank" rel="noopener noreferrer">
                            <LinkIcon />
                            {t('api.summary.viewDocs')}
                        </RefLink>
                    </RefRow>
                </SectionContainer>
            )}

            <SummaryAboutSection />
        </SummaryTabWrapper>
    );
};
