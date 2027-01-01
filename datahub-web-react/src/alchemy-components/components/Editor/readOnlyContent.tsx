import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretRight } from '@phosphor-icons/react/dist/csr/CaretRight';
import React, { ComponentType, useEffect, useState } from 'react';
import styled from 'styled-components';

import { Button } from '@components/components/Button';
import {
    FILE_ATTRS,
    TEXT_FILE_TYPES_TO_PREVIEW,
    getFileTypeFromFilename,
    handleFileDownload,
} from '@components/components/Editor/extensions/fileDragDrop/fileUtils';
import { DATAHUB_MENTION_ATTRS } from '@components/components/Editor/extensions/mentions/constants';
import { URL_ATTRIBUTES, isSafeHref, isSafeImageSource, scrubSrcset } from '@components/components/Editor/readOnlyHtml';
import type { EditorMentionViewProps } from '@components/components/Editor/types';
import { FileNode } from '@components/components/FileNode/FileNode';
import { MermaidDiagram } from '@components/components/MermaidDiagram/MermaidDiagram';

import { safeUrl } from '@utils/urlUtils';

const VOID_TAGS = new Set([
    'area',
    'base',
    'br',
    'col',
    'embed',
    'hr',
    'img',
    'input',
    'link',
    'meta',
    'param',
    'source',
    'track',
    'wbr',
]);

// HTML boolean attributes are present with an empty value (`disabled=""`). React reads an empty
// string as false, so the ones read-only markdown can produce are passed as booleans: task-list
// checkboxes (`disabled`, `readonly`) and expanded `<details>` sections (`open`).
const REACT_BOOLEAN_ATTR_NAMES: Record<string, string> = {
    disabled: 'disabled',
    readonly: 'readOnly',
    open: 'open',
};

const CHECKABLE_INPUT_TYPES = new Set(['checkbox', 'radio']);

const REACT_ATTR_NAMES: Record<string, string> = {
    class: 'className',
    for: 'htmlFor',
    colspan: 'colSpan',
    rowspan: 'rowSpan',
    tabindex: 'tabIndex',
};

const FileCard = styled.div`
    display: block;
    max-width: 100%;
`;

const PreviewImage = styled.img`
    display: block;
    max-width: 100%;
    margin-top: 8px;
`;

const PreviewFrame = styled.iframe`
    display: block;
    width: 100%;
    max-width: 100%;
    height: 400px;
    margin-top: 8px;
    border: none;
    border-radius: 8px;
`;

const PreviewVideo = styled.video`
    display: block;
    width: 50%;
    min-width: 150px;
    max-width: 100%;
    margin-top: 8px;
    border-radius: 8px;
`;

const PreviewText = styled.pre`
    max-height: 400px;
    margin-top: 8px;
    overflow: auto;
    white-space: pre-wrap;
`;

const InlineFileChip = styled.button`
    display: inline;
    padding: 0;
    border: 0;
    background: none;
    color: inherit;
    font: inherit;
    cursor: pointer;
`;

type FileCardProps = {
    url: string;
    name: string;
    type: string;
    size: string;
    id: string;
};

function ReadOnlyFileCard({ url, name, type, size, id }: FileCardProps) {
    const fileType = type || getFileTypeFromFilename(name);
    const previewSrc = isSafeHref(url) ? safeUrl(url) : '';
    const isImage = fileType.startsWith('image/');
    const isPdf = fileType === 'application/pdf';
    const isVideo = fileType.startsWith('video/');
    const isText = TEXT_FILE_TYPES_TO_PREVIEW.some((prefix) => fileType.startsWith(prefix));
    const canPreview = Boolean(previewSrc) && (isImage || isPdf || isVideo || isText);
    // Collapsed until asked. A line-clamped card (search, schema, announcement) must not
    // mount a 400px iframe or fetch the file on first paint.
    const [open, setOpen] = useState(false);
    const [text, setText] = useState<string | null>(null);

    useEffect(() => {
        if (!open || !isText || !previewSrc) return undefined;
        let cancelled = false;
        fetch(previewSrc)
            .then((response) => (response.ok ? response.text() : Promise.reject(new Error('preview failed'))))
            .then((body) => {
                if (!cancelled) setText(body);
            })
            .catch(() => {
                if (!cancelled) setText(null);
            });
        return () => {
            cancelled = true;
        };
    }, [open, isText, previewSrc]);

    return (
        <FileCard
            className="file-node"
            data-testid={`file-node-${name}`}
            data-file-url={url}
            data-file-name={name}
            data-file-type={fileType}
            data-file-size={size}
            data-file-id={id}
        >
            <FileNode
                fileName={name}
                onClick={() => handleFileDownload(url, name)}
                extraRightContent={
                    canPreview ? (
                        <Button
                            icon={{ icon: open ? CaretDown : CaretRight }}
                            variant="text"
                            data-testid={`file-preview-toggle-${name}`}
                            onClick={() => setOpen((visible) => !visible)}
                        />
                    ) : null
                }
            />
            {open && isImage && previewSrc && <PreviewImage src={previewSrc} alt={name} />}
            {open && isPdf && previewSrc && <PreviewFrame src={previewSrc} title={name} />}
            {open && isVideo && previewSrc && (
                <PreviewVideo controls preload="metadata">
                    <source src={previewSrc} type={fileType} />
                </PreviewVideo>
            )}
            {open && isText && text !== null && <PreviewText>{text}</PreviewText>}
        </FileCard>
    );
}

function ReadOnlyFileChip({ url, name }: { url: string; name: string }) {
    return (
        <InlineFileChip
            type="button"
            className="file-node"
            data-testid={`file-node-${name}`}
            onClick={() => {
                if (isSafeHref(url)) handleFileDownload(url, name);
            }}
        >
            {name}
        </InlineFileChip>
    );
}

const FONT_SIZE_VALUE =
    /^(?:0|[1-9]\d{0,3}(?:\.\d+)?(?:px|em|rem|%|pt)|smaller|larger|xx-small|x-small|small|medium|large|x-large|xx-large)$/i;

function fontSizeFromStyle(style: string): string | undefined {
    let fontSize: string | undefined;
    style.split(';').forEach((declaration) => {
        const separator = declaration.indexOf(':');
        if (separator < 0) return;
        const property = declaration.slice(0, separator).trim().toLowerCase();
        const value = declaration.slice(separator + 1).trim();
        if (property === 'font-size' && FONT_SIZE_VALUE.test(value)) fontSize = value;
    });
    return fontSize;
}

const URL_ATTRIBUTE_NAMES = new Set<string>(URL_ATTRIBUTES);

const REACT_URL_ATTRIBUTE_NAMES: Record<string, string> = {
    formaction: 'formAction',
    'xlink:href': 'xlinkHref',
};

function urlAttributeName(attr: Attr): string {
    const name = attr.name.toLowerCase();
    if (name === 'xlink:href' || (attr.prefix === 'xlink' && attr.localName.toLowerCase() === 'href')) {
        return 'xlink:href';
    }
    return name;
}

function elementAttributes(element: HTMLElement): Record<string, unknown> {
    const props: Record<string, unknown> = {};
    Array.from(element.attributes).forEach((attr) => {
        const name = urlAttributeName(attr);
        if (name.startsWith('on') || name === 'style') return;
        if (Object.hasOwn(REACT_BOOLEAN_ATTR_NAMES, name)) {
            props[REACT_BOOLEAN_ATTR_NAMES[name]] = true;
            return;
        }
        if (name === 'srcset') {
            const allowImageData = element.tagName === 'IMG';
            const srcset = scrubSrcset(attr.value, allowImageData ? isSafeImageSource : isSafeHref);
            if (srcset === null) return;
            props.srcSet = srcset;
            return;
        }
        if (URL_ATTRIBUTE_NAMES.has(name)) {
            const safe =
                name === 'src' && element.tagName === 'IMG' ? isSafeImageSource(attr.value) : isSafeHref(attr.value);
            if (!safe) return;
            props[REACT_URL_ATTRIBUTE_NAMES[name] ?? name] = attr.value;
            return;
        }
        props[REACT_ATTR_NAMES[name] ?? attr.name] = attr.value;
    });
    // Controlled rather than defaultChecked: nodes are keyed by position, so an input reused for
    // new content must take its checked state from that content.
    if (element.tagName === 'INPUT' && CHECKABLE_INPUT_TYPES.has((element.getAttribute('type') ?? '').toLowerCase())) {
        props.checked = element.hasAttribute('checked');
        props.readOnly = true;
    }
    const fontSize = fontSizeFromStyle(element.getAttribute('style') ?? '');
    if (fontSize) props.style = { fontSize };
    return props;
}

const TABLE_TAGS = new Set(['table', 'thead', 'tbody', 'tfoot', 'tr', 'colgroup']);

function fileCardProps(node: HTMLElement) {
    return {
        url: node.getAttribute(FILE_ATTRS.url) ?? '',
        name: node.getAttribute(FILE_ATTRS.name) ?? '',
        type: node.getAttribute(FILE_ATTRS.type) ?? '',
        size: node.getAttribute(FILE_ATTRS.size) ?? '',
        id: node.getAttribute(FILE_ATTRS.id) ?? '',
    };
}

const BLOCK_TAGS_WITH_PHRASING = new Set(['p', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6']);

// Inline wrappers. A div card cannot sit inside these, or inside a paragraph that contains them.
const PHRASING_TAGS = new Set([
    'a',
    'abbr',
    'b',
    'bdi',
    'bdo',
    'cite',
    'code',
    'data',
    'dfn',
    'del',
    'em',
    'i',
    'ins',
    'kbd',
    'mark',
    'q',
    's',
    'samp',
    'small',
    'span',
    'strong',
    'sub',
    'sup',
    'time',
    'u',
    'var',
]);

function meaningfulChildren(element: HTMLElement): ChildNode[] {
    return Array.from(element.childNodes).filter(
        (child) => !(child.nodeType === Node.TEXT_NODE && !child.textContent?.trim()),
    );
}

// The file span may be wrapped in emphasis (`**[file](url)**`) and still be the only content.
function soleFileNode(element: HTMLElement): HTMLElement | null {
    const children = meaningfulChildren(element);
    const only = children.length === 1 ? children[0] : undefined;
    // A failing `is HTMLElement` predicate would narrow the remaining element to `never`.
    if (!(only instanceof HTMLElement)) return null;
    if (only.classList.contains('file-node')) return only;
    if (PHRASING_TAGS.has(only.tagName.toLowerCase())) return soleFileNode(only);
    return null;
}

const MERMAID_LANGUAGE_CLASS = /(?:^|\s)language-mermaid(?:\s|$)/i;

/** The diagram source of a ```mermaid fence, which markdown renders as `<pre><code class="language-mermaid">`. */
function mermaidSource(element: HTMLElement): string | null {
    if (element.tagName !== 'PRE') return null;
    const children = meaningfulChildren(element);
    const code = children.length === 1 ? children[0] : undefined;
    if (!(code instanceof HTMLElement) || code.tagName !== 'CODE') return null;
    if (!MERMAID_LANGUAGE_CLASS.test(code.getAttribute('class') ?? '')) return null;
    return code.textContent ?? '';
}

export type ReadOnlyRenderOptions = {
    mentionView?: ComponentType<EditorMentionViewProps>;
};

function mentionProps(node: HTMLElement): EditorMentionViewProps {
    const urn = node.getAttribute(DATAHUB_MENTION_ATTRS.urn) ?? '';
    // Same fallback as the editor's parseDOM, for mention spans written as raw HTML.
    const name = node.getAttribute(DATAHUB_MENTION_ATTRS.name) || node.textContent?.replace(/^@/, '') || urn;
    return { urn, name };
}

function nodeToReact(
    node: ChildNode,
    key: string,
    options: ReadOnlyRenderOptions,
    mentionUrns: Set<string>,
    parentTag?: string,
): React.ReactNode {
    if (node.nodeType === Node.TEXT_NODE) {
        const text = node.textContent ?? '';
        if (!text || (parentTag && TABLE_TAGS.has(parentTag) && !text.trim())) return null;
        return <React.Fragment key={key}>{text}</React.Fragment>;
    }
    if (!(node instanceof HTMLElement)) return null;

    if (node.classList.contains('file-node')) {
        if (parentTag && (BLOCK_TAGS_WITH_PHRASING.has(parentTag) || PHRASING_TAGS.has(parentTag))) {
            return (
                <ReadOnlyFileChip
                    key={key}
                    url={node.getAttribute(FILE_ATTRS.url) ?? ''}
                    name={node.getAttribute(FILE_ATTRS.name) ?? ''}
                />
            );
        }
        return <ReadOnlyFileCard key={key} {...fileCardProps(node)} />;
    }

    const { mentionView: MentionView } = options;
    if (MentionView && node.hasAttribute(DATAHUB_MENTION_ATTRS.urn)) {
        const mention = mentionProps(node);
        if (mention.urn) mentionUrns.add(mention.urn);
        // The wrapper keeps the mention attributes but not the `mentions` class: that class
        // styles the plain `@name` text, and the view draws its own chip.
        return (
            <span
                key={key}
                {...{ [DATAHUB_MENTION_ATTRS.urn]: mention.urn, [DATAHUB_MENTION_ATTRS.name]: mention.name }}
            >
                <MentionView urn={mention.urn} name={mention.name} readOnly />
            </span>
        );
    }

    const tag = node.tagName.toLowerCase();
    // A file card is a div. It can replace a paragraph or heading whose only content is the file,
    // including when emphasis wraps that file. A file mentioned in a sentence stays an inline chip.
    if (BLOCK_TAGS_WITH_PHRASING.has(tag)) {
        const file = soleFileNode(node);
        if (file) return <ReadOnlyFileCard key={key} {...fileCardProps(file)} />;
    }

    const props = { ...elementAttributes(node), key };
    if (VOID_TAGS.has(tag)) return React.createElement(tag, props);

    const children = Array.from(node.childNodes).map((child, index) =>
        nodeToReact(child, `${key}-${index}`, options, mentionUrns, tag),
    );
    const element = React.createElement(tag, props, children);

    // The code block stays as the fallback, so the source shows while mermaid loads
    // and in place of a diagram that does not parse.
    const diagram = mermaidSource(node);
    if (diagram !== null && diagram.trim()) {
        return <MermaidDiagram key={key} content={diagram} fallback={element} />;
    }
    return element;
}

export type ReadOnlyContent = {
    nodes: React.ReactNode;
    /** URNs of the mentions rendered with `mentionView`, in document order, without duplicates. */
    mentionUrns: string[];
};

/** Sanitized HTML, with file spans replaced by the file card and mention spans by `mentionView`. */
export function readOnlyHtmlToReact(html: string, options: ReadOnlyRenderOptions = {}): ReadOnlyContent {
    if (typeof DOMParser === 'undefined') {
        return { nodes: <div dangerouslySetInnerHTML={{ __html: html }} />, mentionUrns: [] };
    }
    const doc = new DOMParser().parseFromString(html, 'text/html');
    const mentionUrns = new Set<string>();
    const nodes = Array.from(doc.body.childNodes).map((node, index) =>
        nodeToReact(node, `readonly-${index}`, options, mentionUrns),
    );
    return { nodes, mentionUrns: Array.from(mentionUrns) };
}
