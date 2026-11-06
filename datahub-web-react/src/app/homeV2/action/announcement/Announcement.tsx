import { Heading, Text } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

import { Editor } from '@components/components/Editor';

import { toRelativeTimeString } from '@app/sharedV2/time/timeUtils';

import { Post } from '@types';

const Content = styled.div`
    max-height: 368px;
    overflow: auto;
    /* Hide scrollbar for Chrome, Safari, and Opera */
    &::-webkit-scrollbar {
        display: none;
    }
`;

const Body = styled.div`
    display: flex;
    justify-content: center;
    align-items: start;
    flex-direction: column;
    padding: 0px;
`;

const Title = styled(Heading)`
    word-break: break-word;
    margin-bottom: 10px;
`;

type Props = {
    announcement: Post;
};

export const Announcement = ({ announcement }: Props) => {
    const timestamp = announcement?.lastModified?.time;
    return (
        <Content>
            <Body>
                <Title type="h3" size="2xl" weight="semiBold">
                    {announcement?.content?.title}
                </Title>
                <Editor className="test-editor" content={announcement?.content?.description || ''} readOnly />
                {timestamp && (
                    <Text size="sm" color="textTertiary">
                        {toRelativeTimeString(timestamp)}
                    </Text>
                )}
            </Body>
        </Content>
    );
};
