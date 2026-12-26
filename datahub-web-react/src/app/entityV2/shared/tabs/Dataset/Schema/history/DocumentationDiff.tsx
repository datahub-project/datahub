import React, { Suspense, lazy, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import {
    PARAM_DESCRIPTION,
    PARAM_PREVIOUS_DESCRIPTION,
} from '@app/entityV2/shared/tabs/Dataset/Schema/history/HistorySidebar.utils';
import { SuspenseBlock } from '@app/sharedV2/SuspenseBlock';

import { ChangeEvent, ChangeOperationType } from '@types';

// Only shown after "show diff" is clicked, so keep the diff library out of the logged-in shell bundle.
const DocumentationDiffViewer = lazy(
    () => import('@app/entityV2/shared/tabs/Dataset/Schema/history/DocumentationDiff.components'),
);

// Strip surrounding triple-backtick fences so the diff sees clean text.
function stripCodeFences(text: string): string {
    return text.replace(/^```[a-z]*\n?/i, '').replace(/\n?```\s*$/, '');
}

function getParameter(parameters?: Array<{ key?: string | null; value?: string | null }> | null, key?: string): string {
    return parameters?.find((p) => p.key === key)?.value ?? '';
}

const DiffContainer = styled.div`
    margin-top: 6px;
    max-height: 320px;
    overflow-y: auto;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 4px;
    font-size: 12px;

    /* tighten up the react-diff-viewer table */
    table {
        width: 100%;
    }
    pre {
        font-family: 'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace;
        font-size: 12px;
        line-height: 1.5;
        white-space: pre-wrap;
        word-break: break-word;
    }
`;

const ToggleLink = styled.span`
    color: ${(props) => props.theme.colors.hyperlinks};
    cursor: pointer;
    font-size: 12px;
    margin-left: 4px;
    &:hover {
        text-decoration: underline;
    }
`;

const SummaryLine = styled.span`
    color: ${(props) => props.theme.colors.textSecondary};
    font-size: 13px;
`;

interface Props {
    changeEvent: ChangeEvent;
    /** Previous description inherited from the prior version, used for ADD events in all-versions mode. */
    inheritedPreviousDescription?: string;
}

function DocumentationDiff({ changeEvent, inheritedPreviousDescription }: Props) {
    const { t: tc } = useTranslation('common.actions');
    const [expanded, setExpanded] = useState(false);

    const newText = stripCodeFences(getParameter(changeEvent.parameters, PARAM_DESCRIPTION));
    const prevText = stripCodeFences(getParameter(changeEvent.parameters, PARAM_PREVIOUS_DESCRIPTION));

    const op = changeEvent.operation;
    const isModifyOp = op === ChangeOperationType.Modify;
    // Descriptions are often stored as an empty string instead of being unset (e.g. on glossary terms, where
    // the field is required), so the backend reports the first description, or clearing one, as a MODIFY.
    const isAdd = op === ChangeOperationType.Add || (isModifyOp && !prevText && !!newText);
    const isRemove = op === ChangeOperationType.Remove || (isModifyOp && !!prevText && !newText);
    const isModify = isModifyOp && !!prevText && !!newText;

    // For ADD and REMOVE without a previous value, fall back to old text-based display.
    const hasDiff = isModify || isAdd || isRemove;
    if (!hasDiff) return null;

    // ADD in all-versions mode: use the prior version's last known description so the diff
    // shows what changed between versions instead of an all-green "everything added" view.
    const inheritedPrev = inheritedPreviousDescription ? stripCodeFences(inheritedPreviousDescription) : '';
    const addedOver = op === ChangeOperationType.Add ? inheritedPrev : '';
    const oldValue = isAdd ? addedOver : prevText || newText;
    const newValue = isRemove ? '' : newText || prevText;

    let summaryKey: string;
    if (isAdd) summaryKey = 'documentationAdded';
    else if (isRemove) summaryKey = 'documentationRemoved';
    else summaryKey = 'documentationUpdated';

    const summary = tc(summaryKey);

    return (
        <>
            <SummaryLine>{summary}</SummaryLine>
            <ToggleLink onClick={() => setExpanded((prev) => !prev)}>
                {expanded ? tc('hideDiff') : tc('showDiff')}
            </ToggleLink>
            {expanded && (
                <DiffContainer data-testid="documentation-diff-content">
                    <Suspense fallback={<SuspenseBlock />}>
                        <DocumentationDiffViewer oldValue={oldValue} newValue={newValue} />
                    </Suspense>
                </DiffContainer>
            )}
        </>
    );
}

export default DocumentationDiff;
