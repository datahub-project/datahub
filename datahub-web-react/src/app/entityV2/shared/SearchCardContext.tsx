import React from 'react';

import type { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';

interface SearchCardContextType {
    showRemovalFromList: boolean;
    onRemove?: () => void;
    removeText?: string;
    hiddenMenuItems?: EntityMenuItems[];
}

const defaultContext: SearchCardContextType = {
    showRemovalFromList: false,
    removeText: '',
};

export const SearchCardContext = React.createContext<SearchCardContextType>(defaultContext);

export function useSearchCardContext() {
    return React.useContext(SearchCardContext);
}
