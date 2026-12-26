import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { useLocation } from 'react-router';

import { ModalContext } from '@components/components/Modal/ModalContext';

import ActorPill from '@app/sharedV2/owners/ActorPill';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { CorpUser, EntityType } from '@types';

const user = {
    __typename: 'CorpUser',
    urn: 'urn:li:corpuser:test',
    type: EntityType.CorpUser,
    username: 'test',
} as CorpUser;

const CurrentPath = () => <div data-testid="current-path">{useLocation().pathname}</div>;

const renderPill = (props: Partial<React.ComponentProps<typeof ActorPill>>, { isInsideModal = false } = {}) => {
    const onParentClick = vi.fn();
    render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer initialEntries={['/start']}>
                <ModalContext.Provider value={{ isInsideModal }}>
                    {/* eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions */}
                    <div onClick={onParentClick}>
                        <ActorPill actor={user} {...props} />
                    </div>
                    <CurrentPath />
                </ModalContext.Provider>
            </TestPageContainer>
        </MockedProvider>,
    );
    return { onParentClick };
};

describe('ActorPill', () => {
    it.each([
        { hideLink: true, isInsideModal: true },
        { hideLink: true, isInsideModal: false },
        { hideLink: false, isInsideModal: true },
        { hideLink: false, isInsideModal: false },
    ])('only removes the actor when the close icon is clicked (%o)', ({ hideLink, isInsideModal }) => {
        const onClose = vi.fn();
        const { onParentClick } = renderPill({ onClose, hideLink }, { isInsideModal });

        const closeIcon = screen.getByTestId(`remove-owner-${user.urn}`);
        const followsLink = fireEvent.click(closeIcon) && closeIcon.closest('a') !== null;

        expect(onClose).toHaveBeenCalledTimes(1);
        expect(followsLink).toBe(false);
        expect(screen.getByTestId('current-path')).toHaveTextContent('/start');
        expect(onParentClick).not.toHaveBeenCalled();
    });

    it('renders no link when hideLink is set', () => {
        renderPill({ hideLink: true }, { isInsideModal: true });

        expect(screen.getByTestId('owner-name')).toBeInTheDocument();
        expect(screen.queryByRole('link')).not.toBeInTheDocument();
    });

    it('navigates to the actor when the pill body is clicked', () => {
        renderPill({ onClose: vi.fn() });

        fireEvent.click(screen.getByTestId('owner-name'));

        expect(screen.getByTestId('current-path')).toHaveTextContent(`/user/${user.urn}`);
    });
});
