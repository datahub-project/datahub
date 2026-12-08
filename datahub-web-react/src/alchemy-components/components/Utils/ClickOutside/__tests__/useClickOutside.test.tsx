import { fireEvent, render, screen } from '@testing-library/react';
import React, { useEffect, useRef } from 'react';

import useClickOutside from '@components/components/Utils/ClickOutside/useClickOutside';

function Harness({ onClickOutside }: { onClickOutside: () => void }) {
    const wrapperRef = useRef<HTMLDivElement>(null);
    const stopperRef = useRef<HTMLDivElement>(null);
    const options = useRef({ wrappers: [wrapperRef] }).current;
    useClickOutside(onClickOutside, options);

    // Like React Flow's pane, which stops mousedown with a native listener
    useEffect(() => {
        const stopper = stopperRef.current;
        const stop = (event: MouseEvent) => event.stopImmediatePropagation();
        stopper?.addEventListener('mousedown', stop);
        return () => stopper?.removeEventListener('mousedown', stop);
    }, []);

    return (
        <>
            <div ref={wrapperRef} data-testid="inside" />
            <div data-testid="outside" />
            <div ref={stopperRef} data-testid="stops-propagation" />
        </>
    );
}

describe('useClickOutside', () => {
    it('calls back for clicks outside the wrappers only', () => {
        const onClickOutside = vi.fn();
        render(<Harness onClickOutside={onClickOutside} />);

        fireEvent.mouseDown(screen.getByTestId('inside'));
        expect(onClickOutside).not.toHaveBeenCalled();

        fireEvent.mouseDown(screen.getByTestId('outside'));
        expect(onClickOutside).toHaveBeenCalledTimes(1);
    });

    it('calls back when the clicked element stops propagation', () => {
        const onClickOutside = vi.fn();
        render(<Harness onClickOutside={onClickOutside} />);

        fireEvent.mouseDown(screen.getByTestId('stops-propagation'));
        expect(onClickOutside).toHaveBeenCalledTimes(1);
    });
});
