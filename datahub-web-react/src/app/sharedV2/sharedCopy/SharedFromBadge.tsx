import { Pill, Popover } from '@components';
import { ShareNetwork } from '@phosphor-icons/react/dist/csr/ShareNetwork';
import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { SharedCopyOrigin, getSharedCopyOrigin } from '@app/sharedV2/sharedCopy/sharedCopy.utils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { CustomPropertiesEntry, EntityType, Maybe, SubTypes } from '@types';

const OriginDetails = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;
    max-width: 320px;
    font-size: 12px;
    color: ${(props) => props.theme.colors.text};
`;

const SecondaryText = styled.span`
    color: ${(props) => props.theme.colors.textSecondary};
`;

const OriginLink = styled(Link)`
    font-weight: 600;
    color: ${(props) => props.theme.colors.hyperlinks};
    word-break: break-all;
`;

type Props = {
    customProperties?: Maybe<CustomPropertiesEntry[]>;
    subTypes?: Maybe<SubTypes>;
};

type OriginDetailsProps = {
    origin: SharedCopyOrigin;
};

function SharedCopyOriginDetails({ origin }: OriginDetailsProps) {
    const { t } = useTranslation('entity.shared.components');
    const entityRegistry = useEntityRegistry();

    return (
        <OriginDetails data-testid="shared-copy-origin">
            <span data-testid="shared-copy-origin-name">
                {origin.urn ? (
                    <Trans
                        t={t}
                        i18nKey="sharedCopy.copyOf"
                        values={{ origin: origin.displayName }}
                        components={{
                            originLink: <OriginLink to={entityRegistry.getEntityUrl(EntityType.Dataset, origin.urn)} />,
                        }}
                    />
                ) : (
                    t('sharedCopy.copyOfUnlinked', { origin: origin.displayName })
                )}
            </span>
            {/* When the account is all we know, it is already the name above. */}
            {origin.account && origin.account !== origin.displayName && (
                <SecondaryText>{t('sharedCopy.sourceAccount', { account: origin.account })}</SecondaryText>
            )}
            {!origin.urn && (
                <SecondaryText data-testid="shared-copy-origin-not-linked">
                    {t('sharedCopy.originNotLinked')}
                </SecondaryText>
            )}
        </OriginDetails>
    );
}

export default function SharedFromBadge({ customProperties, subTypes }: Props) {
    const { t } = useTranslation('entity.shared.components');
    const origin = getSharedCopyOrigin(customProperties, subTypes);

    if (!origin) {
        return null;
    }

    return (
        <Popover content={<SharedCopyOriginDetails origin={origin} />} placement="bottom">
            <span>
                <Pill
                    label={t('sharedCopy.label')}
                    leftIcon={ShareNetwork}
                    size="sm"
                    variant="outline"
                    color="primary"
                    clickable={false}
                    dataTestId="shared-from-badge"
                />
            </span>
        </Popover>
    );
}
