import i18next from 'i18next';
import { describe, expect, it } from 'vitest';

import { AssertionStatusSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/acrylTypes';
import {
    getContractSummaryMessage,
    getContractSummaryTitle,
} from '@app/entityV2/shared/tabs/Dataset/Validations/contract/utils';

import { DataContractState } from '@types';

const passing: AssertionStatusSummary = {
    passing: 2,
    failing: 0,
    erroring: 0,
    initializing: 0,
    notRunning: 0,
    total: 2,
    totalAssertions: 2,
};

describe('contract summary for a deprecated contract', () => {
    it('uses the deprecated title', () => {
        expect(getContractSummaryTitle(DataContractState.Deprecated, passing)).toBe(
            i18next.t('entity.profile.validations:contractStatus.deprecated'),
        );
    });

    it('keeps the assertion status in the message', () => {
        expect(getContractSummaryMessage(DataContractState.Deprecated, passing)).toBe(
            i18next.t('entity.profile.validations:contractMessage.deprecated', {
                status: getContractSummaryMessage(DataContractState.Active, passing),
            }),
        );
    });
});
