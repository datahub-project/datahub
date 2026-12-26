export function checkIfMac(): boolean {
    return (navigator as any).userAgentData
        ? (navigator as any).userAgentData.platform.toLowerCase().includes('mac')
        : navigator.userAgent.toLowerCase().includes('mac');
}

/** Label for the search-bar focus shortcut (⌘K on Mac, Ctrl+K elsewhere). */
export function getCommandKShortcutLabel(): string {
    return checkIfMac() ? '⌘K' : 'Ctrl+K';
}

/**
 * Whether the event is the search-bar focus shortcut: ⌘K on all platforms, Ctrl+K off Mac.
 * Matches by keyCode (75 is 'K') so the shortcut works on non-Latin keyboard layouts.
 */
export function isCommandKEvent(event: KeyboardEvent): boolean {
    if (event.shiftKey || event.altKey || event.keyCode !== 75) return false;
    return event.metaKey || (!checkIfMac() && event.ctrlKey);
}
