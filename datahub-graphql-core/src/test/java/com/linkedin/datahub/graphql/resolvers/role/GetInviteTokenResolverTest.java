package com.linkedin.datahub.graphql.resolvers.role;

import static com.linkedin.datahub.graphql.TestUtils.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.invite.InviteTokenAuthorizationException;
import com.datahub.authentication.invite.InviteTokenService;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.generated.GetInviteTokenInput;
import com.linkedin.datahub.graphql.generated.InviteToken;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GetInviteTokenResolverTest {
  private static final String ROLE_URN_STRING = "urn:li:dataHubRole:Admin";
  private static final String INVITE_TOKEN_STRING = "inviteToken";
  private static final long EXPIRES_AT = 1_700_000_000_000L;
  private InviteTokenService _inviteTokenService;
  private GetInviteTokenResolver _resolver;
  private DataFetchingEnvironment _dataFetchingEnvironment;
  private Authentication _authentication;
  private OperationContext opContext;

  @BeforeMethod
  public void setupTest() throws Exception {
    _inviteTokenService = mock(InviteTokenService.class);
    _dataFetchingEnvironment = mock(DataFetchingEnvironment.class);
    _authentication = mock(Authentication.class);
    opContext = mock(OperationContext.class);
    when(opContext.getAuthentication()).thenReturn(_authentication);
    _resolver = new GetInviteTokenResolver(_inviteTokenService);
  }

  @Test
  public void testNotAuthorizedFails() {
    QueryContext mockContext = getMockDenyContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);

    assertThrows(() -> _resolver.get(_dataFetchingEnvironment).join());
  }

  @Test
  public void testPasses() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);
    when(_inviteTokenService.issueInviteToken(any(OperationContext.class), any(), eq(false)))
        .thenReturn(new InviteTokenService.IssuedInviteToken(INVITE_TOKEN_STRING, EXPIRES_AT));

    GetInviteTokenInput input = new GetInviteTokenInput();
    input.setRoleUrn(ROLE_URN_STRING);
    when(_dataFetchingEnvironment.getArgument(eq("input"))).thenReturn(input);

    final InviteToken result = _resolver.get(_dataFetchingEnvironment).join();
    assertEquals(result.getInviteToken(), INVITE_TOKEN_STRING);
    assertEquals(result.getExpiresAt(), Long.valueOf(EXPIRES_AT));
  }

  @Test
  public void testRoleDeniedMapsToAuthorizationException() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);
    when(_inviteTokenService.issueInviteToken(any(OperationContext.class), any(), eq(false)))
        .thenThrow(new InviteTokenAuthorizationException("denied"));

    GetInviteTokenInput input = new GetInviteTokenInput();
    input.setRoleUrn(ROLE_URN_STRING);
    when(_dataFetchingEnvironment.getArgument(eq("input"))).thenReturn(input);

    Exception exception =
        expectThrows(Exception.class, () -> _resolver.get(_dataFetchingEnvironment).join());
    assertTrue(exception.getCause() instanceof AuthorizationException);
  }
}
