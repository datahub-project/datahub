import React from 'react';
import styled from 'styled-components';

import LargeModule from '@app/homeV3/module/components/LargeModule';
import { ModuleProps } from '@app/homeV3/module/types';
import { Editor } from '@src/alchemy-components/components/Editor/Editor';

// Read-only Editor already renders borderless with flush content; the wrapper only insets it.
const EditorWrapper = styled.div`
    padding: 8px;
`;

const DocumentationModule = (props: ModuleProps) => {
    const content = props.module.properties.params.richTextParams?.content;
    return (
        <LargeModule {...props} dataTestId="documentation-module">
            <EditorWrapper>
                <Editor content={content} readOnly />
            </EditorWrapper>
        </LargeModule>
    );
};

export default DocumentationModule;
