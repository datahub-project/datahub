import React, { useMemo } from 'react';
import styled from 'styled-components';

import {
    EDITOR_CONTENT_CLASS,
    editorContentCss,
    readOnlyMarkdownCss,
} from '@components/components/Editor/editorContentStyles';
import { readOnlyHtmlToReact } from '@components/components/Editor/readOnlyContent';
import { toReadOnlyHtml } from '@components/components/Editor/readOnlyHtml';
import { EditorProps } from '@components/components/Editor/types';
import useEditorTypographyClassNames from '@components/components/Editor/useEditorTypographyClassNames';

const ReadOnlyRoot = styled.div<{
    $hideBorder?: boolean;
    $compact?: boolean;
    $readOnly?: boolean;
}>`
    font-weight: 400;
    display: flex;
    flex: 1 1 auto;
    border: ${(props) => (props.$readOnly || props.$hideBorder ? 'none' : `1px solid ${props.theme.colors.border}`)};
    border-radius: 12px;

    .remirror-theme,
    .remirror-editor-wrapper {
        flex: 1 1 100%;
        display: flex;
        flex-direction: column;
        max-width: 100%;
    }

    /* Stylis glues a nested selector that starts with ":" onto the parent, the
       same way it does for :hover. Without the descendant combinator these rules
       match the root and never reach the content node, so white-space stays
       nowrap inside the properties table. :where() keeps the defaults below
       caller overrides on the same class (summary padding, compact margin, line limit). */
    & :where(.${EDITOR_CONTENT_CLASS}) {
        ${editorContentCss}
        ${readOnlyMarkdownCss}
        /* Wrapping is opt-in per caller. Forcing it here wraps long descriptions in
           places that were laid out on one line, which makes them the largest
           paint on the page. */
        white-space: inherit;
    }
`;

const Placeholder = styled.div`
    color: ${(props) => props.theme.colors.textDisabled};
`;

export function ReadOnlyEditor(props: EditorProps) {
    const {
        content,
        className,
        placeholder,
        dataTestId,
        onKeyDown,
        onPaste,
        hideBorder,
        compact,
        mentionView,
        mentionsProvider: MentionsProvider,
    } = props;
    const html = useMemo(() => toReadOnlyHtml(content ?? ''), [content]);
    const { nodes, mentionUrns } = useMemo(() => readOnlyHtmlToReact(html, { mentionView }), [html, mentionView]);
    const contentNodes =
        MentionsProvider && mentionUrns.length ? (
            <MentionsProvider urns={mentionUrns}>{nodes}</MentionsProvider>
        ) : (
            nodes
        );
    const isEmpty = !content?.trim();
    const typographyClassNames = useEditorTypographyClassNames();
    const contentClassName = [EDITOR_CONTENT_CLASS, 'remirror-editor', ...typographyClassNames].join(' ');

    return (
        <ReadOnlyRoot
            className={className}
            data-testid={dataTestId}
            $readOnly
            $hideBorder={hideBorder}
            $compact={compact}
            onKeyDownCapture={onKeyDown}
            onPasteCapture={onPaste}
        >
            {/* Class names match the editable shell so existing viewer CSS (line limits,
                announcement padding) still applies. This node is not ProseMirror. */}
            <div className="remirror-theme">
                <div className="remirror-editor-wrapper">
                    {isEmpty ? (
                        <Placeholder className={contentClassName}>{placeholder}</Placeholder>
                    ) : (
                        <div className={contentClassName}>{contentNodes}</div>
                    )}
                </div>
            </div>
        </ReadOnlyRoot>
    );
}
