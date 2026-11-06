import { Divider, Popover, Text } from '@components';
import { ArrowBendDownLeft } from '@phosphor-icons/react/dist/csr/ArrowBendDownLeft';
import { Rows } from '@phosphor-icons/react/dist/csr/Rows';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

const FIELD_PATH_SEPARATOR = '.';
const MIRROR_X_TRANSFORM = 'scaleX(-1)';

const FieldPathWrapper = styled.div`
    display: flex;
    align-self: center;
    stroke: ${(props) => props.theme.colors.bg};
`;

const PopoverContentWrapper = styled.span`
    color: ${(props) => props.theme.colors.text};
`;
const FieldName = styled(Text)`
    display: block;
    overflow: hidden;
    cursor: pointer;
    word-break: break-word;
`;

const StyledDivider = styled(Divider)`
    margin: 5px 5px 5px 0;
`;
const RowIconContainer = styled.div`
    position: relative;
    display: flex;
    align-items: center;
`;
const DepthContainer = styled.div`
    height: 13px;
    width: 13px;
    border-radius: 50%;
    background: ${(props) => props.theme.colors.bg};
    margin-left: -7px;
    margin-top: -12px;
    display: flex;
    align-items: center;
`;

const DepthNumber = styled(Text)`
    margin-left: 4px;
`;

interface Props {
    displayName: string;
    setExpandedDrawerFieldPath: (fieldPath: string | null) => void;
}

export default function FieldPath({ displayName, setExpandedDrawerFieldPath }: Props) {
    const { t } = useTranslation('entity.profile.schema');
    const displayNameTokens = displayName.split('.');
    const isNestedField = displayNameTokens.length > 1;
    if (!isNestedField) {
        return null;
    }
    const content = (
        <PopoverContentWrapper>
            <Text type="span" size="sm">
                {t('fieldPath.levelsNested', { count: displayNameTokens.length })}
            </Text>
            <StyledDivider />
            {displayNameTokens.map((token, idx) => (
                <FieldName
                    type="span"
                    size="sm"
                    onClick={() =>
                        setExpandedDrawerFieldPath(displayNameTokens.slice(0, idx + 1).join(FIELD_PATH_SEPARATOR))
                    }
                >
                    {idx !== 0 && (
                        <ArrowBendDownLeft
                            style={{
                                transform: MIRROR_X_TRANSFORM,
                                paddingLeft: 6,
                                fontSize: 14,
                                fontWeight: 'bolder',
                            }}
                        />
                    )}
                    {idx === displayNameTokens.length - 1 ? <strong>{token}</strong> : token}
                </FieldName>
            ))}
        </PopoverContentWrapper>
    );
    return (
        <FieldPathWrapper>
            <Popover content={content} overlayStyle={{ minWidth: 200 }}>
                <RowIconContainer className="row-icon">
                    <Rows size={16} />
                    <DepthContainer className="depth-container">
                        <DepthNumber type="span" size="xs" color="textBrand" lineHeight="none" className="depth-text">
                            {displayNameTokens.length}
                        </DepthNumber>
                    </DepthContainer>
                </RowIconContainer>
            </Popover>
        </FieldPathWrapper>
    );
}
