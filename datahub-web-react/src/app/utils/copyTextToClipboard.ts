/**
 * Copies `text` to the clipboard. Falls back to `execCommand('copy')` where the Clipboard API is
 * missing (outside a secure context, such as DataHub served over plain HTTP). Throws when the
 * browser refuses the copy.
 */
export const copyTextToClipboard = async (text: string): Promise<void> => {
    if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
        return;
    }

    // Put focus back on the copy control once the hidden textarea is gone.
    const previousFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.opacity = '0';
    document.body.appendChild(textarea);
    textarea.focus();
    textarea.select();

    try {
        if (!document.execCommand('copy')) {
            throw new Error('Browser rejected clipboard copy');
        }
    } finally {
        document.body.removeChild(textarea);
        previousFocus?.focus();
    }
};
