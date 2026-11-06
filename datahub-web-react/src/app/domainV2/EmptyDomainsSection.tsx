import { EmptyState } from '@components';
import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import React from 'react';
import { useTranslation } from 'react-i18next';

interface Props {
    title?: string;
    setIsCreatingDomain: React.Dispatch<React.SetStateAction<boolean>>;
    description?: React.ReactNode;
    icon?: React.ReactNode;
}

function EmptyDomainsSection(props: Props) {
    const { title, description, setIsCreatingDomain, icon } = props;
    const { t } = useTranslation('governance.domain');
    return (
        <EmptyState
            title={title ?? ''}
            description={description}
            image={icon}
            action={{
                label: t('empty.createButton'),
                icon: { icon: Plus },
                variant: 'secondary',
                onClick: () => setIsCreatingDomain(true),
            }}
        />
    );
}

export default EmptyDomainsSection;
