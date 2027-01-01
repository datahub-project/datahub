import React from 'react';

export type StepKey = string;

export interface Step {
    label: string;
    subTitle?: React.ReactNode;
    key: StepKey;
    content: React.ReactNode;
    completedByDefault?: boolean;
}

/**
 * Validates the current step before going to the next step or submitting. Throw to stay on the step.
 * Submit uses the state from before this call, so state updates made here are not part of the submitted state.
 */
export type OnNextHandler = () => void;

export interface MultiStepFormContextType<TState, TStep extends Step = Step, TSubmitOptions = any> {
    steps: TStep[];
    state: TState;
    updateState: (newState: Partial<TState>) => void;

    submit: (options?: TSubmitOptions) => void;
    cancel: () => void;

    totalSteps: number;
    currentStepIndex: number;
    getCurrentStep: () => TStep | undefined;

    canGoToNext: () => boolean;
    setOnNextHandler: (handler: OnNextHandler | undefined) => void;
    goToNext: () => void;
    canGoToPrevious: () => boolean;
    goToPrevious: () => void;
    goToStep: (key: StepKey) => void;
    isStepVisited: (key: StepKey) => boolean;
    isFinalStep: () => boolean;

    isStepCompleted: (stepKey: StepKey) => boolean;
    isCurrentStepCompleted: () => boolean;
    setCurrentStepCompleted: () => void;
    setCurrentStepUncompleted: () => void;

    isDirty: () => boolean;
}

export type OnCancelArguments = {
    isDirty?: boolean;
};

export interface MultiStepFormProviderProps<TState, TSubmitOptions = any> {
    steps: Step[];
    initialState?: TState;
    initialStepIndex?: number;
    onSubmit?: (state: TState | undefined, options?: TSubmitOptions | undefined) => Promise<void>;
    onCancel?: (args: OnCancelArguments) => void;
    isDirtyChecker?: (initialState: TState | undefined, state: TState | undefined) => boolean;
}
