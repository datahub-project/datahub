import { Button, Modal } from '@components';
import React, { useContext, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { CodeBlock, type CodeBlockProps } from '@components/components/CodeBlock';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';
import { DBT_URN } from '@app/ingest/source/builder/constants';
import EntitySidebarContext from '@app/sharedV2/EntitySidebarContext';
import { useIsEmbeddedProfile } from '@app/sharedV2/useEmbeddedProfileLinkProps';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { GetDataJobQuery } from '@src/graphql/dataJob.generated';

import { GetDatasetQuery } from '@graphql/dataset.generated';
import { EntityType, QueryEntity } from '@types';

const DEFAULT_LANGUAGE = 'sql';
const SOURCE_OPTION = 'source';
const FORMATTED_OPTION = 'formatted';

export function SidebarDatasetViewDefinitionSection() {
    const { t } = useTranslation('entity.shared.containers');
    const baseEntity = useBaseEntity<GetDatasetQuery>();
    const statement = baseEntity?.dataset?.viewProperties?.logic;
    const canViewQueries = baseEntity?.dataset?.privileges?.canViewQueries ?? false;
    const entityRegistry = useEntityRegistry();
    const externalUrl = entityRegistry.getEntityUrl(EntityType.Dataset, baseEntity?.dataset?.urn || '');
    if (!statement || !canViewQueries) return null;

    return (
        <SidebarLogicSection
            title={t('sidebar.logic.viewDefinitionTitle')}
            statement={statement}
            externalUrl={externalUrl}
        />
    );
}

export function SidebarDataJobTransformationLogicSection() {
    const { t } = useTranslation('entity.shared.containers');
    const baseEntity = useBaseEntity<GetDataJobQuery>();
    const statement = baseEntity?.dataJob?.dataTransformLogic?.transforms?.[0]?.queryStatement?.value;
    const canViewQueries = baseEntity?.dataJob?.privileges?.canViewQueries ?? false;
    const entityRegistry = useEntityRegistry();
    const externalUrl = entityRegistry.getEntityUrl(EntityType.DataJob, baseEntity?.dataJob?.urn || '');
    if (!statement || !canViewQueries) return null;

    return (
        <SidebarLogicSection title={t('sidebar.logic.logicTitle')} statement={statement} externalUrl={externalUrl} />
    );
}

type QuerySidebarEntity = QueryEntity & {
    privileges?: { canViewQueries?: boolean | null } | null;
};

export function SidebarQueryLogicSection() {
    const { t } = useTranslation('entity.shared.containers');
    const baseEntity = useBaseEntity<{ entity: QuerySidebarEntity }>();
    const statement = baseEntity?.entity?.properties?.statement?.value;
    const canViewQueries = baseEntity?.entity?.privileges?.canViewQueries ?? false;
    const entityRegistry = useEntityRegistry();
    const externalUrl = entityRegistry.getEntityUrl(EntityType.Query, baseEntity?.entity?.urn || '');
    const { fineGrainedOperations } = useContext(EntitySidebarContext);
    const highlightedStrings = useMemo(
        () => fineGrainedOperations?.map((e) => e.transformOperation)?.filter((s): s is string => !!s),
        [fineGrainedOperations],
    );

    if (!statement || !canViewQueries) return null;

    return (
        <SidebarLogicSection
            title={t('sidebar.logic.logicTitle')}
            statement={statement}
            highlightedStrings={highlightedStrings}
            externalUrl={externalUrl}
        />
    );
}

interface HelperProps {
    title: string;
    statement: string;
    highlightedStrings?: string[];
    externalUrl: string;
}

function SidebarLogicSection({ title, statement, highlightedStrings, externalUrl }: HelperProps) {
    const { t } = useTranslation('entity.shared.containers');
    const { t: tv } = useTranslation('entity.profile.view');
    const { t: tc } = useTranslation('common.actions');
    const isEmbeddedProfile = useIsEmbeddedProfile();
    const [showFullContentModal, setShowFullContentModal] = useState(false);

    const highlightedLineNumbers = new Set(highlightedStrings?.map((s) => findLineNumberToHighlight(statement, s)));
    const baseEntity = useBaseEntity<GetDatasetQuery>();
    const formattedLogic = baseEntity?.dataset?.viewProperties?.formattedLogic;
    const language = baseEntity?.dataset?.viewProperties?.language;

    const canShowFormatted = !!formattedLogic;

    const isDbt = baseEntity?.dataset?.platform?.urn === DBT_URN;
    const [showFormatted, setShowFormatted] = useState(false);
    const languageOptions = canShowFormatted
        ? [
              {
                  label: isDbt ? tv('viewDefinitionTab.formatSource') : tv('viewDefinitionTab.formatRaw'),
                  value: SOURCE_OPTION,
              },
              {
                  label: isDbt ? tv('viewDefinitionTab.formatCompiled') : tv('viewDefinitionTab.formatFormatted'),
                  value: FORMATTED_OPTION,
              },
          ]
        : undefined;
    const selectedLanguage = showFormatted ? FORMATTED_OPTION : SOURCE_OPTION;
    const code = showFormatted ? formattedLogic || statement : statement;
    const codeLanguage = language?.toLowerCase() ?? DEFAULT_LANGUAGE;
    const onLanguageChange = (value: string) => setShowFormatted(value === FORMATTED_OPTION);
    const openFullProfile = () =>
        window.open(`${externalUrl}/${EntityTabPath.VIEW_DEFINITION}`, '_blank', 'noopener,noreferrer');
    const onSeeFull = () => (isEmbeddedProfile ? openFullProfile() : setShowFullContentModal(true));
    const closeModal = () => setShowFullContentModal(false);

    const codeBlockProps: CodeBlockProps = {
        code,
        language: codeLanguage,
        languageLabel: false,
        languageOptions,
        selectedLanguage,
        onLanguageChange,
        showLineNumbers: true,
        highlightedLines: highlightedLineNumbers,
        showCopy: true,
        showHeader: true,
    };

    return (
        <SidebarSection
            title={title}
            content={
                <>
                    <Modal
                        title={title}
                        width="1000px"
                        buttons={[{ text: tc('close'), variant: 'filled', onClick: closeModal }]}
                        open={showFullContentModal}
                        onCancel={closeModal}
                    >
                        <CodeBlock {...codeBlockProps} />
                    </Modal>
                    <CodeBlock {...codeBlockProps} hideLineNumbers maxHeight={320} overflow="auto" />
                    <Button variant="text" onClick={onSeeFull}>
                        {t('sidebar.logic.seeFullButton')}
                    </Button>
                </>
            }
        />
    );
}

/** Find the line number of a target substring in a given string */
function findLineNumberToHighlight(inputString: string, targetSubstring: string) {
    if (!targetSubstring) {
        return -1;
    }

    const lines = inputString.split('\n');

    for (let lineNumber = 0; lineNumber < lines.length; lineNumber++) {
        if (lines[lineNumber].includes(targetSubstring)) {
            // Adding 1 because line numbers are 1-based, not 0-based
            return lineNumber + 1;
        }
    }

    // Return -1 if the target substring is not found in any line
    return -1;
}
