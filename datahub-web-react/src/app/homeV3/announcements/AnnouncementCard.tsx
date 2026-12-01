import React from 'react';

import { Editor } from '@app/sharedV2/editor/Editor';
import { Alert } from '@src/alchemy-components';

import { Post } from '@types';

interface Props {
    announcement: Post;
    onDismiss: (urn: string) => void;
}

export const AnnouncementCard = ({ announcement, onDismiss }: Props) => {
    return (
        <Alert
            variant="brand"
            title={announcement.content.title}
            description={
                announcement.content.description ? (
                    <Editor content={announcement.content.description} readOnly />
                ) : undefined
            }
            onClose={() => onDismiss(announcement.urn)}
        />
    );
};
