package com.datahub.authentication.authenticator;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationException;
import com.datahub.authentication.AuthenticationExpiredException;
import com.datahub.authentication.AuthenticationRequest;
import com.datahub.authentication.AuthenticationUnavailableException;
import com.datahub.authentication.token.ActorNotActiveException;
import com.datahub.authentication.token.TokenException;
import com.datahub.plugins.auth.authentication.Authenticator;
import java.util.List;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class AuthenticatorChainTest {

  @Test
  public void testAuthenticateSuccess() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator mockAuthenticator1 = Mockito.mock(Authenticator.class);
    final Authenticator mockAuthenticator2 = Mockito.mock(Authenticator.class);

    final Authentication mockAuthentication = Mockito.mock(Authentication.class);
    Mockito.when(mockAuthenticator1.authenticate(Mockito.any())).thenReturn(mockAuthentication);
    Mockito.when(mockAuthenticator2.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationException("Failed to authenticate"));

    authenticatorChain.register(mockAuthenticator1);
    authenticatorChain.register(mockAuthenticator2);

    // Verify that the mock authentication is returned on Authenticate.
    final AuthenticationRequest mockContext = Mockito.mock(AuthenticationRequest.class);

    AuthenticationOutcome result = authenticatorChain.authenticate(mockContext, false);

    // Verify that the authentication matches the mock returned by authenticator1
    assertSame(result.authentication(), mockAuthentication);

    // Verify that authenticator2 has not been invoked (short circuit)
    verify(mockAuthenticator2, times(0)).authenticate(any());
  }

  @Test
  public void testAuthenticateFailure() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator mockAuthenticator = Mockito.mock(Authenticator.class);
    Mockito.when(mockAuthenticator.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationException("Failed to authenticate"));

    authenticatorChain.register(mockAuthenticator);

    // Verify that the mock authentication is returned on Authenticate.
    final AuthenticationRequest mockContext = Mockito.mock(AuthenticationRequest.class);

    AuthenticationOutcome result = authenticatorChain.authenticate(mockContext, false);

    // If the authenticator throws, there is no authentication and the reason is reported.
    assertNull(result.authentication());
    assertEquals(result.failureReasons().size(), 1);
    assertTrue(result.failureReasons().get(0).endsWith(": AuthenticationException"));
  }

  @Test
  public void testFailureReasonHoldsClassNamesNeverMessages() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator inactiveActor = Mockito.mock(Authenticator.class);
    final Authenticator thirdPartyFailure = Mockito.mock(Authenticator.class);
    // Messages can carry request content (a username, an issuer, an echoed credential), whether
    // they come from a third-party parser or are written by an authenticator.
    Mockito.when(inactiveActor.authenticate(Mockito.any()))
        .thenThrow(
            new AuthenticationException(
                "message-secret-1", new ActorNotActiveException("message-secret-2")));
    Mockito.when(thirdPartyFailure.authenticate(Mockito.any()))
        .thenThrow(
            new AuthenticationException(
                "message-secret-3",
                new TokenException(
                    "message-secret-4", new IllegalStateException("message-secret-5"))));
    authenticatorChain.register(inactiveActor);
    authenticatorChain.register(thirdPartyFailure);

    final AuthenticationOutcome result =
        authenticatorChain.authenticate(Mockito.mock(AuthenticationRequest.class), false);

    assertEquals(result.failureReasons().size(), 2);
    assertTrue(
        result
            .failureReasons()
            .get(0)
            .endsWith(": AuthenticationException <- ActorNotActiveException"),
        result.failureReasons().toString());
    assertTrue(
        result
            .failureReasons()
            .get(1)
            .endsWith(": AuthenticationException <- TokenException <- IllegalStateException"),
        result.failureReasons().toString());
    assertFalse(result.failureReasons().toString().contains("message-secret"));
  }

  @Test
  public void testDecliningAuthenticatorIsReported() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator declining = Mockito.mock(Authenticator.class);
    final Authenticator failing = Mockito.mock(Authenticator.class);
    Mockito.when(declining.authenticate(Mockito.any())).thenReturn(null);
    Mockito.when(failing.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationException("message-secret"));
    authenticatorChain.register(declining);
    authenticatorChain.register(failing);

    final AuthenticationOutcome result =
        authenticatorChain.authenticate(Mockito.mock(AuthenticationRequest.class), false);

    assertNull(result.authentication());
    final String decliningName =
        declining
            .getClass()
            .getName()
            .substring(declining.getClass().getName().lastIndexOf('.') + 1);
    final String failingName =
        failing.getClass().getName().substring(failing.getClass().getName().lastIndexOf('.') + 1);
    assertEquals(
        result.failureReasons(),
        List.of(failingName + ": AuthenticationException", decliningName + ": declined"));
  }

  @Test
  public void testAuthenticateUnavailableThrowsAfterChain() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator unavailableAuthenticator = Mockito.mock(Authenticator.class);
    final Authenticator failingAuthenticator = Mockito.mock(Authenticator.class);
    Mockito.when(unavailableAuthenticator.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationUnavailableException("store down", null));
    Mockito.when(failingAuthenticator.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationException("Failed to authenticate"));
    authenticatorChain.register(unavailableAuthenticator);
    authenticatorChain.register(failingAuthenticator);

    final AuthenticationRequest mockContext = Mockito.mock(AuthenticationRequest.class);

    assertThrows(
        AuthenticationUnavailableException.class,
        () -> authenticatorChain.authenticate(mockContext, false));
    // The rest of the chain still ran.
    verify(failingAuthenticator, times(1)).authenticate(any());
  }

  @Test
  public void testAuthenticateUnavailableThenSuccess() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator unavailableAuthenticator = Mockito.mock(Authenticator.class);
    final Authenticator successAuthenticator = Mockito.mock(Authenticator.class);
    final Authentication mockAuthentication = Mockito.mock(Authentication.class);
    Mockito.when(unavailableAuthenticator.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationUnavailableException("store down", null));
    Mockito.when(successAuthenticator.authenticate(Mockito.any())).thenReturn(mockAuthentication);
    authenticatorChain.register(unavailableAuthenticator);
    authenticatorChain.register(successAuthenticator);

    final AuthenticationRequest mockContext = Mockito.mock(AuthenticationRequest.class);

    assertSame(
        authenticatorChain.authenticate(mockContext, false).authentication(), mockAuthentication);
  }

  @Test
  public void testAuthenticateThrows() throws Exception {
    final AuthenticatorChain authenticatorChain = new AuthenticatorChain();
    final Authenticator mockAuthenticator = Mockito.mock(Authenticator.class);
    Mockito.when(mockAuthenticator.authenticate(Mockito.any()))
        .thenThrow(new AuthenticationExpiredException("Failed to authenticate, token has expired"));

    authenticatorChain.register(mockAuthenticator);

    // Verify that the mock authentication is returned on Authenticate.
    final AuthenticationRequest mockContext = Mockito.mock(AuthenticationRequest.class);

    assertThrows(
        AuthenticationExpiredException.class,
        () -> authenticatorChain.authenticate(mockContext, false));
  }
}
