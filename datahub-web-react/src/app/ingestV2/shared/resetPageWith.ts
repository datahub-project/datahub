/**
 * Wraps a filter setter so that changing the filter also goes back to the first page. Both changes
 * happen in the same update, so the list is never queried with the new filter at the old page.
 */
export default function resetPageWith<T>(setFilter: (value: T) => void, setPage: (page: number) => void) {
    return (value: T) => {
        setPage(1);
        setFilter(value);
    };
}
