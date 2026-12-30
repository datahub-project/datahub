import i18next from 'i18next';

// Enum keys map to GraphQL relationship fields and the values are used as comparison keys, so both stay
// stable (English) and must not be translated. User-facing labels are resolved via getRelatedTermTypeLabel.
export enum RelatedTermTypes {
    hasRelatedTerms = 'Contains',
    isRelatedTerms = 'Inherits',
    containedBy = 'Contained by',
    isAChildren = 'Inherited by',
    relatedTerms = 'Related to',
    relatedTermsIncoming = 'Related from',
    hasValue = 'Valid values',
    isValueOf = 'Valid value for',
    synonymOf = 'Synonyms',
    synonymWith = 'Synonym with',
    antonymOf = 'Antonyms',
    antonymWith = 'Antonym with',
    translatesTo = 'Translates to',
    translatedFrom = 'Translated from',
}

const RELATED_TERM_TYPE_LABELS: Record<RelatedTermTypes, () => string> = {
    [RelatedTermTypes.hasRelatedTerms]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.hasRelatedTerms'),
    [RelatedTermTypes.isRelatedTerms]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.isRelatedTerms'),
    [RelatedTermTypes.containedBy]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.containedBy'),
    [RelatedTermTypes.isAChildren]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.isAChildren'),
    // "Related to" reads the same from both terms.
    [RelatedTermTypes.relatedTerms]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.relatedTerms'),
    [RelatedTermTypes.relatedTermsIncoming]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.relatedTerms'),
    [RelatedTermTypes.hasValue]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.hasValue'),
    [RelatedTermTypes.isValueOf]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.isValueOf'),
    // Synonyms and Antonyms read the same from both terms.
    [RelatedTermTypes.synonymOf]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.synonymOf'),
    [RelatedTermTypes.synonymWith]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.synonymOf'),
    [RelatedTermTypes.antonymOf]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.antonymOf'),
    [RelatedTermTypes.antonymWith]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.antonymOf'),
    [RelatedTermTypes.translatesTo]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.translatesTo'),
    [RelatedTermTypes.translatedFrom]: () => i18next.t('entity.types:glossaryTerm.relatedTermType.translatedFrom'),
};

export function getRelatedTermTypeLabel(type: string): string {
    return RELATED_TERM_TYPE_LABELS[type as RelatedTermTypes]?.() ?? type;
}
