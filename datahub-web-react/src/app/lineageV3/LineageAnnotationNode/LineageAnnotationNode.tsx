import { Pill } from '@components';
import React from 'react';

export const LINEAGE_ANNOTATION_NODE_NAME = 'lineage-annotation-node';

interface AnnotationNodeData {
    label: string;
}

interface Props {
    data: AnnotationNodeData;
}

export default function AnnotationNode({ data }: Props) {
    return <Pill label={data.label} color="gray" size="sm" clickable={false} />;
}
