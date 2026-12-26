import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import { Link as LinkIcon } from '@phosphor-icons/react/dist/csr/Link';
import { LinkBreak } from '@phosphor-icons/react/dist/csr/LinkBreak';
import { PencilSimple } from '@phosphor-icons/react/dist/csr/PencilSimple';
import { TextB } from '@phosphor-icons/react/dist/csr/TextB';
import { TextItalic } from '@phosphor-icons/react/dist/csr/TextItalic';
import { TextUnderline } from '@phosphor-icons/react/dist/csr/TextUnderline';
import { FloatingWrapper, useActive, useAttrs, useCommands } from '@remirror/react';
import React, { useMemo, useState } from 'react';
import { createMarkPositioner } from 'remirror/extensions';
import styled from 'styled-components';

import { openEditorLink } from '@components/components/Editor/linkUtils';
import { isSafeHref } from '@components/components/Editor/readOnlyHtml';
import { CommandButton } from '@components/components/Editor/toolbar/CommandButton';
import { CodeIcon } from '@components/components/Editor/toolbar/Icons';
import { LinkModal } from '@components/components/Editor/toolbar/LinkModal';

export const ToolbarContainer = styled.span`
    display: flex;
    align-items: center;
    padding: 2px;
    background-color: ${(props) => props.theme.colors.bg};
    border-radius: 4px;
    box-shadow: ${(props) => props.theme.colors.shadowLg};
    overflow: hidden;
    z-index: 300;
`;

const LinkText = styled.a`
    padding-left: 4px;
    max-width: 250px;
    text-overflow: ellipsis;
    white-space: nowrap;
    overflow: hidden;
    font-size: 14px;
    color: ${(props) => props.theme.colors.textSecondary};

    &:hover {
        color: ${(props) => props.theme.colors.textBrand};
        text-decoration: underline;
    }
`;

export const FloatingToolbar = () => {
    const [isModalVisible, setModalVisible] = useState(false);
    const commands = useCommands();
    const active = useActive(true);

    const linkPositioner = useMemo(() => createMarkPositioner({ type: 'link' }), []);
    const href = (useAttrs().link()?.href as string) ?? '';
    const canOpenLink = !!href && isSafeHref(href);

    const handleEditLink = () => {
        setModalVisible(true);
    };

    const handleClose = () => setModalVisible(false);

    const linkCommmands = (
        <ToolbarContainer>
            <LinkText
                href={canOpenLink ? href : undefined}
                target="_blank"
                rel="noopener noreferrer"
                data-testid="floating-link-href"
            >
                {href}
            </LinkText>
            <CommandButton
                size="small"
                icon={<ArrowSquareOut />}
                commandName="openLink"
                disabled={!canOpenLink}
                onClick={() => openEditorLink(href)}
            />
            <CommandButton size="small" icon={<PencilSimple />} commandName="editLink" onClick={handleEditLink} />
            <CommandButton
                size="small"
                icon={<LinkBreak />}
                commandName="toggleLink"
                onClick={() => commands.removeLink()}
            />
        </ToolbarContainer>
    );

    const shouldShowFloatingToolbar = !(active.link() || active.codeBlock());

    return (
        <>
            <FloatingWrapper positioner={linkPositioner} placement="bottom-start">
                {linkCommmands}
            </FloatingWrapper>
            {shouldShowFloatingToolbar && (
                <FloatingWrapper positioner="selection" placement="top-start">
                    <ToolbarContainer>
                        <CommandButton
                            size="small"
                            icon={<TextB />}
                            commandName="toggleBold"
                            active={active.bold()}
                            onClick={() => commands.toggleBold()}
                        />
                        <CommandButton
                            size="small"
                            icon={<TextItalic />}
                            commandName="toggleItalic"
                            active={active.italic()}
                            onClick={() => commands.toggleItalic()}
                        />
                        <CommandButton
                            size="small"
                            icon={<TextUnderline />}
                            commandName="toggleUnderline"
                            active={active.underline()}
                            onClick={() => commands.toggleUnderline()}
                        />
                        <CommandButton
                            size="small"
                            icon={<LinkIcon />}
                            commandName="updateLink"
                            onClick={handleEditLink}
                        />
                        <CommandButton
                            size="small"
                            icon={<CodeIcon />}
                            commandName="toggleCode"
                            active={active.code()}
                            onClick={() => commands.toggleCode()}
                        />
                    </ToolbarContainer>
                </FloatingWrapper>
            )}
            <LinkModal visible={isModalVisible} handleClose={handleClose} />
        </>
    );
};
