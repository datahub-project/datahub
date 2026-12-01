import { PencilSimple } from '@phosphor-icons/react/dist/csr/PencilSimple';
import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { Button } from '@components/components/Button';
import { OverflowText } from '@components/components/OverflowText';

const Container = styled.span`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    min-width: 0;
    max-width: 100%;
`;

const EditInput = styled.textarea`
    font: inherit;
    color: inherit;
    width: 100%;
    min-width: 120px;
    resize: none;
    padding: 2px 6px;
    border: 1px solid ${(props) => props.theme.colors.borderBrand};
    border-radius: 4px;
    background: ${(props) => props.theme.colors.bg};
    line-height: inherit;
    outline: none;
`;

type Props = {
    value: string;
    /** Called with the new text when the user commits an edit (Enter or blur). Not called when unchanged. */
    onChange: (value: string) => void;
    /** Control editing from outside; otherwise the component manages it. */
    editing?: boolean;
    onStartEdit?: () => void;
    onCancel?: () => void;
    disabled?: boolean;
    /** Truncate with an ellipsis and show the full text in a tooltip when it overflows. */
    ellipsis?: boolean;
    editIcon?: React.ReactNode;
    className?: string;
    dataTestId?: string;
};

/**
 * Text that can be edited in place: a pencil button switches to a text box that saves on Enter or
 * blur and cancels on Escape.
 */
export const EditableText = ({
    value,
    onChange,
    editing,
    onStartEdit,
    onCancel,
    disabled = false,
    ellipsis = false,
    editIcon,
    className,
    dataTestId,
}: Props) => {
    const { t } = useTranslation('alchemy');
    const [localEditing, setLocalEditing] = useState(false);
    const isEditing = editing ?? localEditing;
    const [draft, setDraft] = useState(value);
    const inputRef = useRef<HTMLTextAreaElement>(null);

    useEffect(() => {
        if (isEditing) {
            setDraft(value);
            inputRef.current?.focus();
            inputRef.current?.select();
        }
    }, [isEditing, value]);

    const startEditing = () => {
        if (disabled) return;
        setLocalEditing(true);
        onStartEdit?.();
    };

    const stopEditing = () => setLocalEditing(false);

    const commit = () => {
        stopEditing();
        if (draft !== value) onChange(draft);
        else onCancel?.();
    };

    const cancel = () => {
        stopEditing();
        setDraft(value);
        onCancel?.();
    };

    if (isEditing) {
        return (
            <Container className={className} data-testid={dataTestId}>
                <EditInput
                    ref={inputRef}
                    rows={1}
                    value={draft}
                    disabled={disabled}
                    aria-label={t('editableText.edit')}
                    onChange={(event) => setDraft(event.target.value)}
                    onBlur={commit}
                    onKeyDown={(event) => {
                        if (event.key === 'Enter' && !event.shiftKey) {
                            event.preventDefault();
                            commit();
                        } else if (event.key === 'Escape') {
                            event.preventDefault();
                            cancel();
                        }
                    }}
                />
            </Container>
        );
    }

    return (
        <Container className={className} data-testid={dataTestId}>
            {ellipsis ? <OverflowText text={value} /> : <span>{value}</span>}
            {!disabled && (
                <Button
                    variant="text"
                    color="primary"
                    size="sm"
                    isCircle
                    aria-label={t('editableText.edit')}
                    icon={editIcon ? undefined : { icon: PencilSimple, size: 'md' }}
                    onClick={(event) => {
                        event.stopPropagation();
                        event.preventDefault();
                        startEditing();
                    }}
                >
                    {editIcon}
                </Button>
            )}
        </Container>
    );
};
