import { useLocation } from 'react-router-dom';

import { RESET_TOKEN_PARAM, getAuthTokenFromUrl } from '@app/auth/authTokenUrl';

export default function useGetResetTokenFromUrlParams() {
    const location = useLocation();
    return getAuthTokenFromUrl(location, RESET_TOKEN_PARAM) as string;
}
