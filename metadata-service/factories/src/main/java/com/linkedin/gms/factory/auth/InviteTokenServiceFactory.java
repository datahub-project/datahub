package com.linkedin.gms.factory.auth;

import com.datahub.authentication.invite.InviteTokenService;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.services.SecretService;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;

@Configuration
public class InviteTokenServiceFactory {

  @Autowired
  @Qualifier("dataHubSecretService")
  private SecretService _secretService;

  @Autowired
  @Qualifier("systemOperationContext")
  private OperationContext _systemOperationContext;

  @Autowired private ConfigurationProvider _configurationProvider;

  @Bean(name = "inviteTokenService")
  @Scope("singleton")
  @Nonnull
  protected InviteTokenService getInstance(
      @Qualifier("entityClient") final EntityClient entityClient) throws Exception {
    return new InviteTokenService(
        entityClient,
        _secretService,
        _systemOperationContext,
        _configurationProvider.getAuthentication().getInviteTokens());
  }
}
