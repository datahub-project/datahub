import React from 'react';
import styled from 'styled-components';

import useGetPromptInfo from '@app/entityV2/shared/containers/profile/sidebar/FormInfo/useGetPromptInfo';

const ProgressTrack = styled.div`
    width: 100%;
    height: 6px;
    border-radius: 100px;
    overflow: hidden;
    background-color: ${(props) => props.theme.colors.bg};
`;

const ProgressFill = styled.div<{ $percent: number }>`
    width: ${(props) => props.$percent}%;
    height: 100%;
    border-radius: 100px;
    background: linear-gradient(
        90deg,
        ${(props) => props.theme.colors.buttonFillBrand} 0%,
        ${(props) => props.theme.colors.iconBrand} 100%
    );
    transition: width 0.3s ease;
`;

interface Props {
    formUrn: string;
}
export default function ProgressBar({ formUrn }: Props) {
    const { totalRequiredSchemaFieldPrompts, numRequiredPromptsRemaining, requiredEntityPrompts } =
        useGetPromptInfo(formUrn);
    const totalRequiredPrompts = requiredEntityPrompts.length + totalRequiredSchemaFieldPrompts;
    const percent = ((totalRequiredPrompts - numRequiredPromptsRemaining) / totalRequiredPrompts) * 100;

    return (
        <ProgressTrack role="progressbar" aria-valuenow={percent} aria-valuemin={0} aria-valuemax={100}>
            <ProgressFill $percent={percent} />
        </ProgressTrack>
    );
}
