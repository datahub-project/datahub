import { Text } from '@components';
import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

const StyledParagraph = styled(Text)`
    text-align: justify;
    text-justify: inter-word;
    margin: 40px 0;
`;

function EmptyDomainDescription() {
    const { t } = useTranslation('governance.domain');
    return (
        <>
            <StyledParagraph color="textSecondary">
                <Trans t={t} i18nKey="empty.welcomeParagraph" components={{ bold: <strong /> }} />
            </StyledParagraph>
            <StyledParagraph color="textSecondary">
                <Trans t={t} i18nKey="empty.nestedParagraph" components={{ bold: <strong /> }} />
            </StyledParagraph>
            <StyledParagraph color="textSecondary">
                <Trans t={t} i18nKey="empty.dataProductsParagraph" components={{ bold: <strong /> }} />
            </StyledParagraph>
            <StyledParagraph color="textSecondary">{t('empty.ctaParagraph')}</StyledParagraph>
        </>
    );
}

export default EmptyDomainDescription;
