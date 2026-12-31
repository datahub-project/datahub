import { BUILT_IN_RELATIONSHIPS } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';

import { TermRelationshipType } from '@types';

type BuiltInOption = {
    relationshipType: TermRelationshipType;
    /** The name the graph index and the ontology graph key the relationship type by. */
    graphType: string;
    isIncoming: boolean;
};

/** The built-in relationship an option adds. Its value is what one direction is listed as. */
export function getBuiltInOption(optionValue: string): BuiltInOption | undefined {
    const match = Object.entries(BUILT_IN_RELATIONSHIPS).find(
        ([, builtIn]) => builtIn.outgoing === optionValue || builtIn.incoming === optionValue,
    );
    if (!match) return undefined;
    const [graphType, builtIn] = match;
    return { relationshipType: builtIn.relationshipType, graphType, isIncoming: builtIn.incoming === optionValue };
}

/** Whether the option adds a relationship stored on each picked term, pointing back at this one. */
export function isIncomingOption(optionValue: string): boolean {
    return !!getBuiltInOption(optionValue)?.isIncoming;
}
