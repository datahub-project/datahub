import { FilterRenderer } from '@app/searchV2/filters/render/FilterRenderer';
import { DeprecationRenderer } from '@app/searchV2/filters/render/deprecation/DeprecationRenderer';
import { HasActiveIncidentsRenderer } from '@app/searchV2/filters/render/incident/HasActiveIncidentsRenderer';
import { HasLogicalParentRenderer } from '@app/searchV2/filters/render/logicalParent/HasLogicalParentRenderer';
import { HasSiblingsRenderer } from '@app/searchV2/filters/render/siblings/HasSiblingsRenderer';

export const renderers: Array<FilterRenderer> = [
    new HasActiveIncidentsRenderer(),
    new HasSiblingsRenderer(),
    new HasLogicalParentRenderer(),
    new DeprecationRenderer(),
];
