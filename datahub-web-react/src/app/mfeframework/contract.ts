import type { Theme } from '@conf/theme/types';

export type PresentationTheme = Pick<Theme, 'id' | 'colors' | 'styles'> & { brandSeed?: string };

export interface HostServices {
    theme: PresentationTheme;
    subscribeTheme: (listener: (theme: PresentationTheme) => void) => () => void;
    navigate: (path: string) => void;
}

export type SlotContext =
    | { slot: 'nav.page'; area: 'app' | 'settings'; basePath: string }
    | { slot: 'entity.detail.tab'; entity: { urn: string; type: string } };

export type MountProps = HostServices & { contractVersion: 1 } & SlotContext;

export type Mount = (element: HTMLElement, props: MountProps) => () => void;
