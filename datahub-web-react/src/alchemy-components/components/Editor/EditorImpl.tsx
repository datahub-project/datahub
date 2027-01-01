import { EditorComponent, Remirror, TableComponents, ThemeProvider, useRemirror } from '@remirror/react';
import DOMPurify from 'dompurify';
import React, { forwardRef, useEffect, useImperativeHandle, useMemo } from 'react';
import { ErrorBoundary } from 'react-error-boundary';
import { useMount } from 'react-use';
import {
    BlockquoteExtension,
    BoldExtension,
    BulletListExtension,
    CodeBlockExtension,
    CodeExtension,
    DropCursorExtension,
    FontSizeExtension,
    GapCursorExtension,
    HardBreakExtension,
    HeadingExtension,
    HistoryExtension,
    HorizontalRuleExtension,
    ImageExtension,
    ItalicExtension,
    LinkExtension,
    ListItemExtension,
    MarkdownExtension,
    OrderedListExtension,
    StrikeExtension,
    TableExtension,
    UnderlineExtension,
} from 'remirror/extensions';
import type { CodeBlockOptions } from 'remirror/extensions';
import { useTheme } from 'styled-components';

import { EditorContainer, getEditorTheme } from '@components/components/Editor/EditorTheme';
import { OnChangeMarkdown } from '@components/components/Editor/OnChangeMarkdown';
import RemirrorLocaleProvider from '@components/components/Editor/RemirrorLocaleProvider';
import { registerEditorCodeLanguages } from '@components/components/Editor/editorCodeLanguages';
import { DetailsExtension } from '@components/components/Editor/extensions/details/DetailsExtension';
import { DetailsSummaryExtension } from '@components/components/Editor/extensions/details/DetailsSummaryExtension';
import { FileDragDropExtension } from '@components/components/Editor/extensions/fileDragDrop/FileDragDropExtension';
import { htmlToMarkdown } from '@components/components/Editor/extensions/htmlToMarkdown';
import { markdownToHtml } from '@components/components/Editor/extensions/markdownToHtml';
import { DataHubMentionsExtension } from '@components/components/Editor/extensions/mentions/DataHubMentionsExtension';
import { MermaidPreviewExtension } from '@components/components/Editor/extensions/mermaid/MermaidPreviewExtension';
import { isFollowLinkClick, openEditorLink } from '@components/components/Editor/linkUtils';
import { CodeBlockToolbar } from '@components/components/Editor/toolbar/CodeBlockToolbar';
import { FloatingToolbar } from '@components/components/Editor/toolbar/FloatingToolbar';
import { TableCellMenu } from '@components/components/Editor/toolbar/TableCellMenu';
import { Toolbar } from '@components/components/Editor/toolbar/Toolbar';
import { EditorProps } from '@components/components/Editor/types';
import useEditorTypographyClassNames from '@components/components/Editor/useEditorTypographyClassNames';

import isPresent from '@utils/isPresent';

// Register the full grammar catalog on the shared refractor instance before
// the editor or a file preview asks it to highlight.
registerEditorCodeLanguages();

/**
 * Picks the prism syntax theme that matches the app theme. The light theme's
 * token colors are mid-tone by design and become unreadable on a dark surface,
 * so dark mode needs a genuinely dark-tuned palette rather than a recolored
 * background.
 */
const DARK_THEME_ID = 'themeV2Dark';

function getSyntaxTheme(themeId: string): CodeBlockOptions['syntaxTheme'] {
    return themeId === DARK_THEME_ID ? 'a11y_dark' : 'base16_ateliersulphurpool_light';
}

function createLinkExtension(): LinkExtension {
    const extension = new LinkExtension({ autoLink: true, defaultTarget: '_blank' });
    extension.addHandler('onClick', (event, data) => isFollowLinkClick(event) && openEditorLink(data.href));
    return extension;
}

export const Editor = forwardRef((props: EditorProps, ref) => {
    const {
        content,
        readOnly,
        editingDisabled,
        onChange,
        className,
        placeholder,
        hideHighlightToolbar,
        toolbarStyles,
        dataTestId,
        onKeyDown,
        onPaste,
        hideBorder,
        uploadFileProps,
        fixedBottomToolbar,
        belowToolbar,
        hideToolbar,
        compact,
        mentionsComponent,
        mentionsPicker: MentionsPicker,
        mentionView,
        imageUploadEnabled,
    } = props;
    const styledTheme = useTheme();
    const editorTheme = useMemo(() => getEditorTheme(styledTheme), [styledTheme]);
    const editorClassNames = useEditorTypographyClassNames();
    const syntaxTheme = getSyntaxTheme(styledTheme.id);
    const isDarkTheme = styledTheme.id === DARK_THEME_ID;

    const { manager, state, getContext } = useRemirror({
        extensions: () => [
            new DetailsExtension(),
            new DetailsSummaryExtension(),
            new BlockquoteExtension(),
            new BoldExtension({}),
            new BulletListExtension({}),
            new CodeBlockExtension({ syntaxTheme }),
            new CodeExtension(),
            new DataHubMentionsExtension({ mentionView }),
            new DropCursorExtension({
                color: styledTheme.colors.borderBrandFocused,
                width: 2,
            }),
            new HardBreakExtension(),
            new HeadingExtension({}),
            new HistoryExtension({}),
            new HorizontalRuleExtension({}),
            new FileDragDropExtension({
                uploadFileProps,
            }),
            new GapCursorExtension(), // required to allow cursor placement next to non-editable inline elements
            new ImageExtension({ enableResizing: !readOnly }),
            new ItalicExtension(),
            createLinkExtension(),
            new ListItemExtension({}),
            new MermaidPreviewExtension({ dark: isDarkTheme }),
            new MarkdownExtension({ htmlSanitizer: DOMPurify.sanitize, htmlToMarkdown, markdownToHtml }),
            new OrderedListExtension(),
            new UnderlineExtension(),
            new StrikeExtension(),
            new TableExtension({ resizable: false }),
            new FontSizeExtension({}),
        ],
        content,
        stringHandler: 'markdown',
    });

    useImperativeHandle(ref, () => getContext(), [getContext]);

    useMount(() => {
        if (!props.doNotFocus) {
            manager.view.focus();
        }
    });
    // The extensions factory only runs on mount, so an editor that is already open
    // when the user toggles dark mode has to be told about the new syntax theme.
    useEffect(() => {
        manager.getExtension(CodeBlockExtension).setOptions({ syntaxTheme });
        manager.getExtension(MermaidPreviewExtension).setOptions({ dark: isDarkTheme });
    }, [manager, syntaxTheme, isDarkTheme]);

    useEffect(() => {
        if (readOnly && isPresent(content)) {
            manager.store.commands.setContent(content);
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [readOnly, content]);

    const defaultMentionsPicker = MentionsPicker ? <MentionsPicker renderOutsideEditor={compact} /> : null;

    return (
        <EditorContainer
            className={className}
            data-testid={dataTestId}
            $readOnly={readOnly}
            onKeyDownCapture={onKeyDown}
            onPasteCapture={onPaste}
            $hideBorder={hideBorder}
            $fixedBottomToolbar={fixedBottomToolbar}
            $compact={compact}
        >
            <ThemeProvider theme={editorTheme}>
                <RemirrorLocaleProvider>
                    <Remirror
                        classNames={editorClassNames}
                        editable={!readOnly && !editingDisabled}
                        manager={manager}
                        initialContent={state}
                        placeholder={placeholder || ''}
                    >
                        {!readOnly && (
                            <>
                                {!hideToolbar && (
                                    <>
                                        <Toolbar
                                            styles={toolbarStyles}
                                            fixedBottom={fixedBottomToolbar}
                                            belowToolbar={belowToolbar}
                                            imageUploadEnabled={imageUploadEnabled}
                                        />
                                        <CodeBlockToolbar />
                                        {!hideHighlightToolbar && <FloatingToolbar />}
                                        <TableComponents tableCellMenuProps={{ Component: TableCellMenu }} />
                                    </>
                                )}
                                {mentionsComponent ? (
                                    // A custom picker that fails (e.g. its lazy chunk can't load) falls
                                    // back to the default dropdown rather than taking the editor down.
                                    <ErrorBoundary fallback={defaultMentionsPicker}>{mentionsComponent}</ErrorBoundary>
                                ) : (
                                    defaultMentionsPicker
                                )}
                                {onChange && <OnChangeMarkdown onChange={onChange} />}
                            </>
                        )}
                        <EditorComponent />
                    </Remirror>
                </RemirrorLocaleProvider>
            </ThemeProvider>
        </EditorContainer>
    );
});
