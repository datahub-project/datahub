package com.datahub.authentication.invite;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.entity.AspectUtils.*;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.authentication.InviteTokenConfiguration;
import com.datahub.authorization.AuthUtil;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.key.InviteTokenKey;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.r2.RemoteInvocationException;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.services.SecretService;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.Collections;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class InviteTokenService {
  private static final String ROLE_FIELD_NAME = "role";
  private static final String HAS_ROLE_FIELD_NAME = "hasRole";
  private final EntityClient _entityClient;
  private final SecretService _secretService;
  private final OperationContext _systemOperationContext;
  private final long _ttlMs;
  private final long _legacyGracePeriodMs;
  private final Clock _clock;

  /** An invite token and the time it stops being redeemable, in epoch milliseconds. */
  public record IssuedInviteToken(@Nonnull String token, long expiresAt) {}

  public InviteTokenService(
      @Nonnull final EntityClient entityClient,
      @Nonnull final SecretService secretService,
      @Nonnull final OperationContext systemOperationContext,
      @Nonnull final InviteTokenConfiguration config) {
    this(entityClient, secretService, systemOperationContext, config, Clock.systemUTC());
  }

  @VisibleForTesting
  InviteTokenService(
      @Nonnull final EntityClient entityClient,
      @Nonnull final SecretService secretService,
      @Nonnull final OperationContext systemOperationContext,
      @Nonnull final InviteTokenConfiguration config,
      @Nonnull final Clock clock) {
    if (config.getTtlMs() <= 0) {
      throw new IllegalArgumentException("authentication.inviteTokens.ttlMs must be positive");
    }
    if (config.getLegacyGracePeriodMs() < 0) {
      throw new IllegalArgumentException(
          "authentication.inviteTokens.legacyGracePeriodMs must not be negative");
    }
    _entityClient = entityClient;
    _secretService = secretService;
    _systemOperationContext = systemOperationContext;
    _ttlMs = config.getTtlMs();
    _legacyGracePeriodMs = config.getLegacyGracePeriodMs();
    _clock = clock;
  }

  public Urn getInviteTokenUrn(@Nonnull final String inviteTokenStr) throws URISyntaxException {
    String hashedInviteTokenStr = _secretService.hashString(inviteTokenStr);
    String inviteTokenUrnStr = String.format("urn:li:inviteToken:%s", hashedInviteTokenStr);
    return Urn.createFromString(inviteTokenUrnStr);
  }

  /**
   * Returns the stored invite token for {@code inviteTokenStr} if one exists, its stored value
   * matches {@code inviteTokenStr}, and it has not expired; otherwise null.
   */
  @Nullable
  public com.linkedin.identity.InviteToken getVerifiedInviteToken(
      @Nonnull OperationContext opContext, @Nonnull final String inviteTokenStr)
      throws URISyntaxException, RemoteInvocationException {
    final Urn inviteTokenUrn = getInviteTokenUrn(inviteTokenStr);
    final EntityResponse inviteTokenEntity =
        _entityClient.getV2(
            opContext,
            INVITE_TOKEN_ENTITY_NAME,
            inviteTokenUrn,
            Collections.singleton(INVITE_TOKEN_ASPECT_NAME));
    if (inviteTokenEntity == null
        || !inviteTokenEntity.getAspects().containsKey(INVITE_TOKEN_ASPECT_NAME)) {
      return null;
    }
    final EnvelopedAspect envelopedAspect =
        inviteTokenEntity.getAspects().get(INVITE_TOKEN_ASPECT_NAME);
    final com.linkedin.identity.InviteToken inviteToken =
        new com.linkedin.identity.InviteToken(envelopedAspect.getValue().data());

    final String storedInviteTokenStr;
    try {
      storedInviteTokenStr =
          _secretService.decrypt(_systemOperationContext, inviteToken.getToken());
    } catch (RuntimeException e) {
      log.warn("Failed to decrypt invite token {}", inviteTokenUrn);
      return null;
    }
    if (!MessageDigest.isEqual(
        storedInviteTokenStr.getBytes(StandardCharsets.UTF_8),
        inviteTokenStr.getBytes(StandardCharsets.UTF_8))) {
      return null;
    }
    if (isExpired(envelopedAspect)) {
      log.info("Rejecting expired invite token {}", inviteTokenUrn);
      return null;
    }
    return inviteToken;
  }

  /**
   * When {@code envelopedAspect}'s invite token stops being redeemable, in epoch milliseconds.
   *
   * <p>Tokens written before invite tokens carried {@code expiresAt} get {@code
   * legacyGracePeriodMs} from when the aspect was created. That time comes from the aspect's
   * created audit stamp, then its system metadata; a token with neither is treated as expired.
   */
  @VisibleForTesting
  long getExpiresAt(@Nonnull final EnvelopedAspect envelopedAspect) {
    final com.linkedin.identity.InviteToken inviteToken =
        new com.linkedin.identity.InviteToken(envelopedAspect.getValue().data());
    if (inviteToken.hasExpiresAt()) {
      return inviteToken.getExpiresAt();
    }
    long createdAt = 0L;
    if (envelopedAspect.hasCreated() && envelopedAspect.getCreated().getTime() > 0) {
      createdAt = envelopedAspect.getCreated().getTime();
    } else if (envelopedAspect.hasSystemMetadata()
        && envelopedAspect.getSystemMetadata().hasLastObserved()
        && envelopedAspect.getSystemMetadata().getLastObserved() > 0) {
      createdAt = envelopedAspect.getSystemMetadata().getLastObserved();
    }
    return createdAt == 0L ? 0L : createdAt + _legacyGracePeriodMs;
  }

  private boolean isExpired(@Nonnull final EnvelopedAspect envelopedAspect) {
    return _clock.millis() >= getExpiresAt(envelopedAspect);
  }

  @Nonnull
  public String getInviteToken(
      @Nonnull OperationContext opContext, @Nullable final String roleUrnStr, boolean regenerate)
      throws Exception {
    return issueInviteToken(opContext, roleUrnStr, regenerate).token();
  }

  /**
   * Returns the invite token for {@code roleUrnStr} with its expiry. A new token replaces the
   * current one when {@code regenerate} is set or the current one has expired, so the link an admin
   * is shown can always be redeemed.
   */
  @Nonnull
  public IssuedInviteToken issueInviteToken(
      @Nonnull OperationContext opContext, @Nullable final String roleUrnStr, boolean regenerate)
      throws Exception {
    // A blank role is an invite with no role. A non-blank role is a role grant: reading, creating,
    // or rotating that link reveals a redeemable secret even when the stored role does not change,
    // which the aspect validator treats as unchanged state.
    final String roleUrn = roleUrnStr == null || roleUrnStr.isBlank() ? null : roleUrnStr;
    if (roleUrn != null
        && !AuthUtil.isAuthorized(opContext, PoliciesConfig.MANAGE_POLICIES_PRIVILEGE)) {
      throw new InviteTokenAuthorizationException(
          "Unauthorized to create or read an invite token for a role. Manage Policies is required.");
    }

    final Filter inviteTokenFilter =
        roleUrn == null ? createInviteTokenFilter() : createInviteTokenFilter(roleUrn);

    final SearchResult searchResult =
        _entityClient.filter(opContext, INVITE_TOKEN_ENTITY_NAME, inviteTokenFilter, null, 0, 10);

    final int numEntities = searchResult.getEntities().size();
    // Regenerating revokes the current link, typically because it leaked: if it can't be deleted,
    // fail rather than report a new link while the old one still works.
    if (regenerate) {
      revokeInviteTokens(opContext, searchResult);
      return createInviteToken(opContext, roleUrn);
    }

    // More than one token is not expected: wipe them all.
    if (numEntities > 1) {
      deleteExistingInviteTokens(opContext, searchResult);
      return createInviteToken(opContext, roleUrn);
    }

    if (numEntities == 0) {
      return createInviteToken(opContext, roleUrn);
    }

    final SearchEntity searchEntity = searchResult.getEntities().get(0);
    final Urn inviteTokenUrn = searchEntity.getEntity();

    final EnvelopedAspect envelopedAspect = getInviteTokenAspect(opContext, inviteTokenUrn);
    if (isExpired(envelopedAspect)) {
      log.info("Replacing expired invite token {}", inviteTokenUrn);
      deleteExistingInviteTokens(opContext, searchResult);
      return createInviteToken(opContext, roleUrn);
    }
    final com.linkedin.identity.InviteToken inviteToken =
        new com.linkedin.identity.InviteToken(envelopedAspect.getValue().data());
    return new IssuedInviteToken(
        _secretService.decrypt(_systemOperationContext, inviteToken.getToken()),
        getExpiresAt(envelopedAspect));
  }

  private EnvelopedAspect getInviteTokenAspect(
      @Nonnull OperationContext opContext, @Nonnull final Urn inviteTokenUrn)
      throws RemoteInvocationException, URISyntaxException {
    final EntityResponse inviteTokenEntity =
        _entityClient.getV2(
            opContext,
            INVITE_TOKEN_ENTITY_NAME,
            inviteTokenUrn,
            Collections.singleton(INVITE_TOKEN_ASPECT_NAME));

    if (inviteTokenEntity == null) {
      throw new RuntimeException(String.format("Invite token %s does not exist", inviteTokenUrn));
    }

    final EnvelopedAspectMap aspectMap = inviteTokenEntity.getAspects();
    // If invite token aspect is not present, create a new one. Otherwise, return existing one.
    if (!aspectMap.containsKey(INVITE_TOKEN_ASPECT_NAME)) {
      throw new RuntimeException(
          String.format(
              "Invite token %s does not contain aspect %s",
              inviteTokenUrn, INVITE_TOKEN_ASPECT_NAME));
    }
    return aspectMap.get(INVITE_TOKEN_ASPECT_NAME);
  }

  private Filter createInviteTokenFilter() {
    final Filter filter = new Filter();
    final ConjunctiveCriterionArray disjunction = new ConjunctiveCriterionArray();
    final ConjunctiveCriterion conjunction = new ConjunctiveCriterion();
    final CriterionArray andCriterion = new CriterionArray();

    final Criterion roleCriterion = buildCriterion(HAS_ROLE_FIELD_NAME, Condition.EQUAL, "false");

    andCriterion.add(roleCriterion);
    conjunction.setAnd(andCriterion);
    disjunction.add(conjunction);
    filter.setOr(disjunction);

    return filter;
  }

  private Filter createInviteTokenFilter(@Nonnull final String roleUrnStr) {
    final Filter filter = new Filter();
    final ConjunctiveCriterionArray disjunction = new ConjunctiveCriterionArray();
    final ConjunctiveCriterion conjunction = new ConjunctiveCriterion();
    final CriterionArray andCriterion = new CriterionArray();

    final Criterion roleCriterion = buildCriterion(ROLE_FIELD_NAME, Condition.EQUAL, roleUrnStr);

    andCriterion.add(roleCriterion);
    conjunction.setAnd(andCriterion);
    disjunction.add(conjunction);
    filter.setOr(disjunction);

    return filter;
  }

  @Nonnull
  private IssuedInviteToken createInviteToken(
      @Nonnull OperationContext opContext, @Nullable final String roleUrnStr) throws Exception {
    String inviteTokenStr = _secretService.generateUrlSafeToken(INVITE_TOKEN_LENGTH);
    String hashedInviteTokenStr = _secretService.hashString(inviteTokenStr);
    InviteTokenKey inviteTokenKey = new InviteTokenKey();
    inviteTokenKey.setId(hashedInviteTokenStr);
    final long expiresAt = _clock.millis() + _ttlMs;
    com.linkedin.identity.InviteToken inviteTokenAspect =
        new com.linkedin.identity.InviteToken()
            .setToken(_secretService.encrypt(opContext, inviteTokenStr))
            .setExpiresAt(expiresAt);
    if (roleUrnStr != null) {
      Urn roleUrn = Urn.createFromString(roleUrnStr);
      inviteTokenAspect.setRole(roleUrn);
    }

    // Ingest new InviteToken aspect
    final MetadataChangeProposal proposal =
        buildMetadataChangeProposal(
            INVITE_TOKEN_ENTITY_NAME, inviteTokenKey, INVITE_TOKEN_ASPECT_NAME, inviteTokenAspect);
    _entityClient.ingestProposal(opContext, proposal);

    return new IssuedInviteToken(inviteTokenStr, expiresAt);
  }

  private void revokeInviteTokens(
      @Nonnull OperationContext opContext, @Nonnull final SearchResult searchResult)
      throws RemoteInvocationException {
    for (final SearchEntity entity : searchResult.getEntities()) {
      _entityClient.deleteEntity(opContext, entity.getEntity());
    }
  }

  private void deleteExistingInviteTokens(
      @Nonnull OperationContext opContext, @Nonnull final SearchResult searchResult) {
    searchResult
        .getEntities()
        .forEach(
            entity -> {
              try {
                _entityClient.deleteEntity(opContext, entity.getEntity());
              } catch (RemoteInvocationException e) {
                log.error(
                    String.format("Failed to delete invite token entity %s", entity.getEntity()),
                    e);
              }
            });
  }
}
