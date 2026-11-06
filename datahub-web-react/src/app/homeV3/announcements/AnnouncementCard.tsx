import React from 'react';

import { Alert } from '@src/alchemy-components';
import { Editor } from '@src/alchemy-components/components/Editor/Editor';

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
