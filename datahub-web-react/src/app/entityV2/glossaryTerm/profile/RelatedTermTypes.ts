import i18next from 'i18next';

// Enum keys map to GraphQL relationship fields and the values are used as comparison keys, so both stay
// stable (English) and must not be translated. User-facing labels are resolved via getRelatedTermTypeLabel.
export enum RelatedTermTypes {
    // Hierarchical
    hasRelatedTerms = 'Contains',
    isRelatedTerms = 'Inherits',
    containedBy = 'Contained by',
    isAChildren = 'Inherited by',
    // Semantic (bidirectional — OUTGOING+INCOMING merged in display, synthetic keys)
    relatedTermsMerged = 'Related to',
    synonymsMerged = 'Synonyms',
    antonymsMerged = 'Antonyms',
    // Translation (directional)
    translatesTo = 'Translates to',
    translatedFrom = 'Translated from',
    // Values (directional)
    hasValue = 'Valid values',
    isValueOf = 'Valid value for',
}

const RELATED_TERM_TYPE_LABELS: Partial<Record<RelatedTermTypes, () => string>> = {
    [RelatedTermTypes.hasRelatedTerms]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.hasRelatedTerms'),
    [RelatedTermTypes.isRelatedTerms]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.isRelatedTerms'),
    [RelatedTermTypes.containedBy]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.containedBy'),
    [RelatedTermTypes.isAChildren]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.isAChildren'),
    [RelatedTermTypes.relatedTermsMerged]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.relatedTerms'),
    [RelatedTermTypes.synonymsMerged]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.synonymOf'),
    [RelatedTermTypes.antonymsMerged]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.antonymOf'),
    [RelatedTermTypes.translatesTo]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.translatesTo'),
    [RelatedTermTypes.translatedFrom]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.translatedFrom'),
    [RelatedTermTypes.hasValue]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.hasValue'),
    [RelatedTermTypes.isValueOf]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.isValueOf'),
};

export function getRelatedTermTypeLabel(type: string): string {
    return RELATED_TERM_TYPE_LABELS[type as RelatedTermTypes]?.() ?? type;
}
