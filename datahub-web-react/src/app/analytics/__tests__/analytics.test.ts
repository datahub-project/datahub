import Analytics from 'analytics';

import {
    THIRD_PARTY_LOGGING_KEY,
    buildEventContext,
    getMergedTrackingOptions,
    trackEvent,
} from '@app/analytics/analytics';
import { getWrappedGAPlugin } from '@app/analytics/plugin/googleAnalytics';

describe('buildEventContext', () => {
    afterEach(() => {
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
        localStorage.removeItem('i18nEnabled');
        localStorage.removeItem('userLanguage');
    });

    it('captures the browser locale so analytics can report language demand', () => {
        vi.spyOn(navigator, 'language', 'get').mockReturnValue('de-DE');

        expect(buildEventContext().language).toEqual('de-DE');
    });

    it('captures the served UI locale separately from the browser locale', () => {
        localStorage.setItem('i18nEnabled', 'true');
        localStorage.setItem('userLanguage', 'null');
        vi.stubGlobal('navigator', {
            language: 'de-DE',
            languages: ['de-DE', 'de'],
            userAgent: 'test-agent',
        });

        expect(buildEventContext()).toMatchObject({
            language: 'de-DE',
            appLanguage: 'de',
        });
    });

    it('uses an explicit in-app language preference as the served locale', () => {
        localStorage.setItem('i18nEnabled', 'true');
        localStorage.setItem('userLanguage', '"pt-BR"');
        vi.stubGlobal('navigator', {
            language: 'de-DE',
            languages: ['de-DE'],
            userAgent: 'test-agent',
        });

        expect(buildEventContext().appLanguage).toEqual('pt-BR');
    });

    it('falls back to English when i18n is disabled', () => {
        localStorage.setItem('i18nEnabled', 'false');
        localStorage.setItem('userLanguage', '"de"');
        vi.stubGlobal('navigator', {
            language: 'de-DE',
            languages: ['de-DE'],
            userAgent: 'test-agent',
        });

        expect(buildEventContext().appLanguage).toEqual('en');
    });

    it('keeps the browser context shared by page views and events', () => {
        // Guards the page/event extraction: both call sites depend on these fields being present.
        expect(buildEventContext()).toMatchObject({
            userAgent: navigator.userAgent,
            language: navigator.language,
            origin: window.location.origin,
        });
    });
});

describe('getMergedTrackingOptions', () => {
    it('should update or create an options object with mixpanel set to the value of what is in localStorage', () => {
        // before anything is set in localStorage
        let trackingOptions = getMergedTrackingOptions();
        expect(trackingOptions).toMatchObject({
            plugins: {
                mixpanel: false,
            },
        });

        localStorage.setItem(THIRD_PARTY_LOGGING_KEY, 'false');
        trackingOptions = getMergedTrackingOptions();
        expect(trackingOptions).toMatchObject({
            plugins: {
                mixpanel: false,
            },
        });

        localStorage.setItem(THIRD_PARTY_LOGGING_KEY, 'true');
        trackingOptions = getMergedTrackingOptions();
        expect(trackingOptions).toMatchObject({
            plugins: {
                mixpanel: true,
            },
        });
    });

    it('gates Google Analytics by the name its plugin registers under', () => {
        // analytics matches the plugins option by plugin name, so a key that differs from it gates nothing.
        const gaPluginName = getWrappedGAPlugin(['G-TEST']).name;
        expect(Object.keys(getMergedTrackingOptions().plugins)).toContain(gaPluginName);
    });
});

describe('trackEvent', () => {
    function instanceWithDestinations() {
        const datahub = vi.fn();
        const mixpanel = vi.fn();
        const instance = Analytics({
            app: 'test',
            plugins: [
                { name: 'datahub', track: ({ payload }) => datahub(payload.properties) },
                { name: 'mixpanel', track: ({ payload }) => mixpanel(payload.properties) },
            ],
        });
        return { instance, datahub, mixpanel };
    }

    const thirdPartyOn = { plugins: { mixpanel: true } };

    it('keeps shown result urns in DataHub and sends third parties the rest of the view', async () => {
        const { instance, datahub, mixpanel } = instanceWithDestinations();
        const view = { type: 'SearchResultsViewEvent', query: 'orders', searchId: 'id-1', resultUrns: ['urn:li:a'] };

        await trackEvent(instance, view.type, view, thirdPartyOn);

        expect(datahub).toHaveBeenCalledTimes(1);
        expect(datahub).toHaveBeenCalledWith(expect.objectContaining(view));
        expect(mixpanel).toHaveBeenCalledTimes(1);
        expect(mixpanel.mock.calls[0][0]).toMatchObject({ query: 'orders', searchId: 'id-1' });
        expect(mixpanel.mock.calls[0][0]).not.toHaveProperty('resultUrns');
    });

    it('keeps the typed text and shown suggestions of an autocomplete pick in DataHub', async () => {
        const { instance, datahub, mixpanel } = instanceWithDestinations();
        const pick = { type: 'SelectAutoCompleteOption', query: 'ord', suggestionUrns: ['urn:li:a'], optionType: 'x' };

        await trackEvent(instance, pick.type, pick, thirdPartyOn);

        expect(datahub).toHaveBeenCalledWith(expect.objectContaining(pick));
        expect(mixpanel.mock.calls[0][0]).toMatchObject({ optionType: 'x' });
        expect(mixpanel.mock.calls[0][0]).not.toHaveProperty('query');
        expect(mixpanel.mock.calls[0][0]).not.toHaveProperty('suggestionUrns');
    });
});
