import { DocumentNode, OperationVariables, useMutation } from '@apollo/client';

import { EntityTabPath } from '@app/entityV2/shared/constants';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { PageRoutes } from '@conf/Global';

import { DeleteApplicationDocument } from '@graphql/application.generated';
import { DeleteAssertionDocument } from '@graphql/assertion.generated';
import { DeleteBusinessAttributeDocument } from '@graphql/businessAttribute.generated';
import { DeleteDataProductDocument } from '@graphql/dataProduct.generated';
import { DeleteDomainDocument } from '@graphql/domain.generated';
import { DeleteGlossaryEntityDocument } from '@graphql/glossary.generated';
import { RemoveGroupDocument } from '@graphql/group.generated';
import { BatchUpdateSoftDeletedDocument } from '@graphql/mutations.generated';
import { DeleteTagDocument } from '@graphql/tag.generated';
import { RemoveUserDocument } from '@graphql/user.generated';
import { EntityType } from '@types';

/**
 * Returns a relative redirect path which is used after an Entity has been deleted from it's profile page.
 *
 * @param type the entity type being deleted
 */
export const getEntityProfileDeleteRedirectPath = (type: EntityType, entityData: GenericEntityProperties | null) => {
    const domain = entityData?.domain?.domain;
    switch (type) {
        case EntityType.CorpGroup:
        case EntityType.CorpUser:
        case EntityType.Application:
        case EntityType.Tag:
        case EntityType.Dataset:
            // Return Home. A dataset is only deletable from its profile when it's a logical model;
            // sending the user Home avoids leaving them on the now-deleted entity page.
            return '/';
        case EntityType.Domain:
            return `${PageRoutes.DOMAINS}`;
        case EntityType.GlossaryNode:
        case EntityType.GlossaryTerm:
            // Return to glossary page.
            return '/glossary';
        case EntityType.DataProduct:
            // Return to Data Products tab of the domain it was part of
            if (domain) {
                return `/domain/${domain.urn}/${EntityTabPath.DATA_PRODUCTS}`;
            }
            return PageRoutes.MARKETPLACE;
        case EntityType.BusinessAttribute:
            return `${PageRoutes.BUSINESS_ATTRIBUTE}`;
        default:
            return () => undefined;
    }
};

type DeleteEntityMutation = {
    document: DocumentNode;
    toVariables: (urn: string) => OperationVariables;
};

const byUrn = (urn: string) => ({ urn });

/**
 * The mutation that deletes an entity of a particular type, or undefined when the type cannot be
 * deleted from the UI.
 *
 * TODO: Push this back into the entity registry.
 */
export function getDeleteEntityMutation(type: EntityType): DeleteEntityMutation | undefined {
    switch (type) {
        // No dedicated delete mutation: soft-delete (Status.removed), e.g. logical models.
        case EntityType.Dataset:
            return {
                document: BatchUpdateSoftDeletedDocument,
                toVariables: (urn) => ({ input: { urns: [urn], deleted: true } }),
            };
        case EntityType.CorpGroup:
            return { document: RemoveGroupDocument, toVariables: byUrn };
        case EntityType.CorpUser:
            return { document: RemoveUserDocument, toVariables: byUrn };
        case EntityType.Assertion:
            return { document: DeleteAssertionDocument, toVariables: byUrn };
        case EntityType.Domain:
            return { document: DeleteDomainDocument, toVariables: byUrn };
        case EntityType.Tag:
            return { document: DeleteTagDocument, toVariables: byUrn };
        case EntityType.GlossaryNode:
        case EntityType.GlossaryTerm:
            return { document: DeleteGlossaryEntityDocument, toVariables: byUrn };
        case EntityType.DataProduct:
            return { document: DeleteDataProductDocument, toVariables: byUrn };
        case EntityType.BusinessAttribute:
            return { document: DeleteBusinessAttributeDocument, toVariables: byUrn };
        case EntityType.Application:
            return { document: DeleteApplicationDocument, toVariables: byUrn };
        default:
            return undefined;
    }
}

/**
 * Returns a function that deletes an entity of the given type by urn, or undefined when the type
 * cannot be deleted. Every type calls the same single useMutation: a component reused for another
 * entity type (an index-keyed search result row) must call the same hooks, or React crashes.
 */
export function useDeleteEntityMutation(type: EntityType) {
    const mutation = getDeleteEntityMutation(type);
    // A type that cannot be deleted still needs a mutation document; it is never executed.
    const [mutate] = useMutation(mutation?.document ?? BatchUpdateSoftDeletedDocument);
    if (!mutation) return undefined;
    return (urn: string) => mutate({ variables: mutation.toVariables(urn) });
}
