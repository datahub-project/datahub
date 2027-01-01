import React, { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { ViewBuilderForm } from '@app/entityV2/view/builder/ViewBuilderForm';
import { ViewBuilderMode } from '@app/entityV2/view/builder/types';
import { DEFAULT_BUILDER_STATE, ViewBuilderState } from '@app/entityV2/view/types';
import { hasAtLeastOneValidCondition } from '@app/entityV2/view/utils';
import ClickOutside from '@app/sharedV2/ClickOutside';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import { Modal } from '@src/alchemy-components';
import { ModalButton } from '@src/alchemy-components/components/Modal/Modal';

type Props = {
    mode: ViewBuilderMode;
    urn?: string;
    initialState?: ViewBuilderState;
    onSubmit: (input: ViewBuilderState) => void;
    onCancel?: () => void;
};

const MODAL_WIDTH = '60%';
const MODAL_WRAP_CLASS = 'view-builder-modal';
const CLICK_OUTSIDE_CLASS = 'test-builder-modal';
const MODAL_WRAP_PROPS = { style: { overflow: 'hidden' } };
// Flex column so the inner result lists shrink to fit on short viewports instead of being clipped.
// The filters list keeps a minimum height; below it the body scrolls.
const MODAL_BODY_STYLE = {
    overflowX: 'hidden' as const,
    overflowY: 'auto' as const,
    maxHeight: '75vh',
    display: 'flex',
    flexDirection: 'column' as const,
};

export const ViewBuilderModal = ({ mode, urn, initialState, onSubmit, onCancel }: Props) => {
    const { t } = useTranslation('entity.views');
    const { t: tc } = useTranslation('common.actions');
    const [viewBuilderState, setViewBuilderState] = useState<ViewBuilderState>(initialState || DEFAULT_BUILDER_STATE);
    const [showConfirmationModal, setShowConfirmationModal] = useState(false);
    const previousUrnRef = useRef<string | undefined>(urn);

    useEffect(() => {
        if (urn !== previousUrnRef.current) {
            setViewBuilderState(initialState || DEFAULT_BUILDER_STATE);
            previousUrnRef.current = urn;
        }
    }, [urn, initialState]);

    // A search template alone is enough: the View then scopes nothing and changes only the ranking
    const hasFilters = hasAtLeastOneValidCondition(viewBuilderState?.definition?.logicalPredicate);
    const hasSearchTemplate = !!viewBuilderState.searchTemplate?.trim();
    const canSave = viewBuilderState.name && viewBuilderState.viewType && (hasFilters || hasSearchTemplate);

    const titleText = useMemo(() => {
        if (mode === ViewBuilderMode.PREVIEW) return t('builder.titlePreview');
        return urn !== undefined ? t('builder.titleEdit') : t('builder.titleCreate');
    }, [mode, urn, t]);

    const footerButtons: ModalButton[] = useMemo(() => {
        const buttons: ModalButton[] = [
            {
                text: tc('cancel'),
                variant: 'text',
                color: 'gray',
                onClick: () => onCancel?.(),
                buttonDataTestId: 'view-builder-cancel',
            },
        ];

        if (mode === ViewBuilderMode.EDITOR) {
            buttons.push({
                text: tc('save'),
                onClick: () => onSubmit(viewBuilderState),
                disabled: !canSave,
                buttonDataTestId: 'view-builder-save',
            });
        }

        return buttons;
    }, [mode, onCancel, onSubmit, viewBuilderState, canSave, tc]);

    return (
        <ClickOutside onClickOutside={() => setShowConfirmationModal(true)} wrapperClassName={CLICK_OUTSIDE_CLASS}>
            <Modal
                wrapClassName={MODAL_WRAP_CLASS}
                wrapProps={MODAL_WRAP_PROPS}
                bodyStyle={MODAL_BODY_STYLE}
                buttons={footerButtons}
                title={titleText}
                subtitle={t('builder.subtitle')}
                onCancel={() => onCancel?.()}
                data-testid="view-modal"
                width={MODAL_WIDTH}
            >
                <ViewBuilderForm urn={urn} mode={mode} state={viewBuilderState} updateState={setViewBuilderState} />
            </Modal>
            <ConfirmationModal
                isOpen={showConfirmationModal}
                handleClose={() => {
                    setShowConfirmationModal(false);
                }}
                handleConfirm={() => {
                    setShowConfirmationModal(false);
                    onCancel?.();
                }}
                modalTitle={t('builder.exitTitle')}
                modalText={t('builder.exitText')}
                confirmButtonText={tc('yes')}
            />
        </ClickOutside>
    );
};
