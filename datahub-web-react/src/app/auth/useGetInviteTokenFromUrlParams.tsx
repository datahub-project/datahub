import { useLocation } from 'react-router-dom';

import { INVITE_TOKEN_PARAM, getAuthTokenFromUrl } from '@app/auth/authTokenUrl';

export default function useGetInviteTokenFromUrlParams() {
    const location = useLocation();
    return getAuthTokenFromUrl(location, INVITE_TOKEN_PARAM) as string;
}
