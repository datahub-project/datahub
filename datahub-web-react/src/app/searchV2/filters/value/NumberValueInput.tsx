import { Input } from '@components';
import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { parseNumberInput } from '@app/searchV2/filters/value/numberUtils';

interface Props {
    value?: string;
    onCommit: (newValue: string) => void;
    placeholder?: string;
    testId?: string;
}

/**
 * A single numeric value for a comparison filter (>, >=, <, <=). Commits on Enter or blur, and only
 * when the text is a valid number that differs from the current value.
 */
export default function NumberValueInput({ value, onCommit, placeholder, testId }: Props) {
    const { t } = useTranslation('search');
    const [text, setText] = useState<string>(value ?? '');

    useEffect(() => setText(value ?? ''), [value]);

    const commit = () => {
        const parsed = parseNumberInput(text);
        if (parsed === undefined) {
            setText(value ?? '');
            return;
        }
        if (String(parsed) !== value) onCommit(String(parsed));
    };

    return (
        <Input
            label=""
            type="number"
            placeholder={placeholder ?? t('filters.enterNumber')}
            inputTestId={testId ?? 'number-filter-input'}
            value={text}
            setValue={setText}
            onBlur={commit}
            onKeyDown={(e) => {
                if (e.key !== 'Enter') return;
                // Keep the Enter away from an enclosing antd menu, which would treat it as an item click.
                e.stopPropagation();
                commit();
            }}
        />
    );
}
