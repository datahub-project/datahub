import { Card, Heading, Text } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

import { Editor } from '@components/components/Editor';

import { toRelativeTimeString } from '@app/sharedV2/time/timeUtils';

import { Post } from '@types';

const Body = styled.div`
    display: flex;
    justify-content: center;
    align-items: start;
    flex-direction: column;
`;

const Title = styled(Heading)`
    word-break: break-word;
    margin-bottom: 10px;
`;

type Props = {
    announcement: Post;
};

export const AnnouncementCard = ({ announcement }: Props) => {
    const timestamp = announcement?.lastModified?.time;
    return (
        <Card isCardClickable={false} padding="20px">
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
        </Card>
    );
};
