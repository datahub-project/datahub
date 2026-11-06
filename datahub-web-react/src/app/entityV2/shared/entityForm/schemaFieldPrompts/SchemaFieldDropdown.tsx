import { CollapsiblePanel, Text } from '@components';
import React, { useState } from 'react';
import styled from 'styled-components';

import Prompt from '@app/entityV2/shared/entityForm/prompts/Prompt';
import DropdownHeader from '@app/entityV2/shared/entityForm/schemaFieldPrompts/DropdownHeader';

import { FormPrompt, SchemaField } from '@types';

const PANEL_TEST_ID = 'schema-field-dropdown';

const HeaderContent = styled(Text).attrs({ type: 'div', size: 'md', weight: 'bold' })`
    flex: 1;
    min-width: 0;
    text-align: left;
`;

interface Props {
    field: SchemaField;
    prompts: FormPrompt[];
    associatedUrn?: string;
}

export default function SchemaFieldDropdown({ field, prompts, associatedUrn }: Props) {
    const [isExpanded, setIsExpanded] = useState(false);

    // CollapsiblePanel keeps its own open state; mirror it from clicks on its header button.
    const onPanelClick = (event: React.MouseEvent<HTMLDivElement>) => {
        if ((event.target as HTMLElement).closest(`[data-testid="${PANEL_TEST_ID}-header"]`)) {
            setIsExpanded((expanded) => !expanded);
        }
    };

    return (
        // eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions -- only observes clicks bubbling from the panel's own header button
        <div onClick={onPanelClick}>
            <CollapsiblePanel
                dataTestId={PANEL_TEST_ID}
                header={
                    <HeaderContent>
                        <DropdownHeader field={field} numPrompts={prompts.length} isExpanded={isExpanded} />
                    </HeaderContent>
                }
            >
                {prompts.map((prompt) => (
                    <Prompt key={prompt.id} prompt={prompt as FormPrompt} field={field} associatedUrn={associatedUrn} />
                ))}
            </CollapsiblePanel>
        </div>
    );
}
