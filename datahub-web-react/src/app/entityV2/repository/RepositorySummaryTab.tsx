import { Pill, Tooltip } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { SummaryTabWrapper } from '@app/entityV2/shared/summary/HeaderComponents';
import SummaryAboutSection from '@app/entityV2/shared/summary/SummaryAboutSection';
import { toLocalDateString, toRelativeTimeString } from '@app/sharedV2/time/timeUtils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { GetRepositoryQuery } from '@graphql/repository.generated';
import { EntityType } from '@types';

const FactsStrip = styled.div`
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
`;

const ExternalLink = styled.a`
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 12px;
    font-weight: 600;
    color: ${(props) => props.theme.colors.hyperlinks};
    &:hover {
        text-decoration: underline;
    }
`;

/**
 * The default landing tab for a Repository. Leads with a repo facts strip
 * (languages, license, branch, visibility, archived, external link, fork-of),
 * then About/README.
 */
export const RepositorySummaryTab = () => {
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    const baseEntity = useBaseEntity<GetRepositoryQuery>();
    const repo = baseEntity?.repository;

    const repoProps = repo?.properties;
    const source = repo?.source;
    const externalUrl = source?.externalUrl || repoProps?.homepageUrl;
    const forkOf = repo?.forkOf;

    return (
        <SummaryTabWrapper>
            <FactsStrip data-testid="repository-summary-facts">
                {repoProps?.languages?.map((lang) => (
                    <Pill key={lang} label={lang} variant="squareOutline" color="gray" size="sm" clickable={false} />
                ))}
                {repoProps?.license && (
                    <Pill label={repoProps.license} variant="squareOutline" color="gray" size="sm" clickable={false} />
                )}
                {repoProps?.defaultBranch && (
                    <Pill
                        label={repoProps.defaultBranch}
                        variant="squareOutline"
                        color="gray"
                        size="sm"
                        clickable={false}
                    />
                )}
                {repoProps?.archived && (
                    <Pill
                        label={t('repository.summary.archived')}
                        variant="squareOutline"
                        color="gray"
                        size="sm"
                        clickable={false}
                    />
                )}
                {repoProps?.created?.time && (
                    <Tooltip showArrow={false} title={toLocalDateString(repoProps.created.time)}>
                        <Pill
                            label={`${t('repository.summary.created')} ${toRelativeTimeString(repoProps.created.time)}`}
                            variant="squareOutline"
                            color="gray"
                            size="sm"
                            clickable={false}
                        />
                    </Tooltip>
                )}
                {repoProps?.lastModified?.time && (
                    <Tooltip showArrow={false} title={toLocalDateString(repoProps.lastModified.time)}>
                        <Pill
                            label={`${t('repository.summary.lastModified')} ${toRelativeTimeString(repoProps.lastModified.time)}`}
                            variant="squareOutline"
                            color="gray"
                            size="sm"
                            clickable={false}
                        />
                    </Tooltip>
                )}
                {externalUrl && (
                    <ExternalLink href={externalUrl} target="_blank" rel="noopener noreferrer">
                        <ArrowSquareOut />
                        {t('repository.summary.viewSource')}
                    </ExternalLink>
                )}
                {forkOf && (
                    <Pill
                        label={`${t('repository.summary.forkOf')} ${forkOf.properties?.name || forkOf.urn}`}
                        labelNode={
                            <>
                                {`${t('repository.summary.forkOf')} `}
                                <Link to={entityRegistry.getEntityUrl(EntityType.Repository, forkOf.urn)}>
                                    {forkOf.properties?.name || forkOf.urn}
                                </Link>
                            </>
                        }
                        variant="squareOutline"
                        color="gray"
                        size="sm"
                        clickable={false}
                    />
                )}
            </FactsStrip>

            <SummaryAboutSection />
        </SummaryTabWrapper>
    );
};
