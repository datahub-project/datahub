export enum ImportUseCase {
    CONTEXT_DOCUMENT = 'CONTEXT_DOCUMENT',
    SKILL = 'SKILL',
}

export enum ImportSourceType {
    FILE_UPLOAD = 'FILE_UPLOAD',
    GITHUB = 'GITHUB',
    GITLAB = 'GITLAB',
    NOTION = 'NOTION',
    CONFLUENCE = 'CONFLUENCE',
    SHAREPOINT = 'SHAREPOINT',
}

/** Context docs import always creates editable native documents by default. */
export const CONTEXT_DOCUMENT_IMPORT_MODE = 'NATIVE' as const;

export type ImportStep = 'source' | 'configure' | 'importing' | 'result';
