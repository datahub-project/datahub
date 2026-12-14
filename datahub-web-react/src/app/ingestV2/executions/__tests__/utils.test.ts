import {
    EXECUTION_REQUEST_STATUS_FAILURE,
    EXECUTION_REQUEST_STATUS_ROLLED_BACK,
    EXECUTION_REQUEST_STATUS_ROLLING_BACK,
    EXECUTION_REQUEST_STATUS_RUNNING,
    EXECUTION_REQUEST_STATUS_SUCCESS,
    EXECUTION_REQUEST_STATUS_TIMEOUT,
} from '@app/ingestV2/executions/constants';
import {
    getExecutionRequestStatusDisplayColor,
    getExecutionRequestStatusDisplayText,
    getExecutionRequestStatusIcon,
    getExecutionRequestSummaryText,
    isExecutionRequestActive,
} from '@app/ingestV2/executions/utils';

describe('isExecutionRequestActive', () => {
    it('should return true if the execution is RUNNING', () => {
        const isExecutionActive = isExecutionRequestActive({
            result: { status: EXECUTION_REQUEST_STATUS_RUNNING },
        } as any);
        expect(isExecutionActive).toBe(true);
    });
    it('should return true if the execution is ROLLING_BACK', () => {
        const isExecutionActive = isExecutionRequestActive({
            result: { status: EXECUTION_REQUEST_STATUS_ROLLING_BACK },
        } as any);
        expect(isExecutionActive).toBe(true);
    });
    it('should return false if the execution is ROLLING_BACK or RUNNING', () => {
        let isExecutionActive = isExecutionRequestActive({
            result: { status: EXECUTION_REQUEST_STATUS_ROLLED_BACK },
        } as any);
        expect(isExecutionActive).toBe(false);

        isExecutionActive = isExecutionRequestActive({ result: { status: EXECUTION_REQUEST_STATUS_SUCCESS } } as any);
        expect(isExecutionActive).toBe(false);

        isExecutionActive = isExecutionRequestActive({ result: { status: EXECUTION_REQUEST_STATUS_FAILURE } } as any);
        expect(isExecutionActive).toBe(false);
    });
});

describe('TIMEOUT status', () => {
    it('is shown as a failure with its own label and summary', () => {
        expect(getExecutionRequestStatusIcon(EXECUTION_REQUEST_STATUS_TIMEOUT)).toBe(
            getExecutionRequestStatusIcon(EXECUTION_REQUEST_STATUS_FAILURE),
        );
        expect(getExecutionRequestStatusDisplayColor(EXECUTION_REQUEST_STATUS_TIMEOUT)).toBe('red');
        const label = getExecutionRequestStatusDisplayText(EXECUTION_REQUEST_STATUS_TIMEOUT);
        expect(label).toBeTruthy();
        expect(label).not.toBe(EXECUTION_REQUEST_STATUS_TIMEOUT);
        expect(label).not.toBe(getExecutionRequestStatusDisplayText(EXECUTION_REQUEST_STATUS_FAILURE));
        expect(getExecutionRequestSummaryText(EXECUTION_REQUEST_STATUS_TIMEOUT)).not.toBe(
            getExecutionRequestSummaryText(EXECUTION_REQUEST_STATUS_FAILURE),
        );
    });
});
