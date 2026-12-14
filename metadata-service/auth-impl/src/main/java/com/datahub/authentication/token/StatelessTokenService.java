package com.datahub.authentication.token;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.AspectRetriever;
import io.datahubproject.metadata.context.ActorContext;
import io.datahubproject.metadata.context.ActorContext.InactiveReason;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtBuilder;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import java.nio.charset.StandardCharsets;
import java.security.Key;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

/**
 * Service responsible for generating JWT tokens for use within DataHub in stateless way. This
 * service is responsible only for generating tokens, it will not do anything else with them.
 */
public class StatelessTokenService {

  protected static final long DEFAULT_EXPIRES_IN_MS = 86400000L; // One day by default
  private static final List<String> SUPPORTED_ALGORITHMS = new ArrayList<>();

  static {
    SUPPORTED_ALGORITHMS.add("HS256"); // Only support HS256 today.
  }

  private final String signingKey;
  private final SignatureAlgorithm signingAlgorithm;
  private final String iss;
  private final OperationContext systemOperationContext;

  public StatelessTokenService(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull final String signingKey,
      @Nonnull final String signingAlgorithm) {
    this(systemOperationContext, signingKey, signingAlgorithm, null);
  }

  public StatelessTokenService(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull final String signingKey,
      @Nonnull final String signingAlgorithm,
      @Nullable final String iss) {
    this.signingKey = Objects.requireNonNull(signingKey);
    this.signingAlgorithm = validateAlgorithm(Objects.requireNonNull(signingAlgorithm));
    this.iss = iss;
    this.systemOperationContext = systemOperationContext;
  }

  /**
   * Generates a JWT for an actor with a default expiration time.
   *
   * <p>Note that the caller of this method is expected to authorize the action of generating a
   * token.
   */
  public String generateAccessToken(@Nonnull final TokenType type, @Nonnull final Actor actor) {
    return generateAccessToken(type, actor, DEFAULT_EXPIRES_IN_MS);
  }

  /**
   * Generates a JWT for an actor with a specific duration in milliseconds.
   *
   * <p>Note that the caller of this method is expected to authorize the action of generating a
   * token.
   */
  @Nonnull
  public String generateAccessToken(
      @Nonnull final TokenType type, @Nonnull final Actor actor, @Nullable final Long expiresInMs) {
    Objects.requireNonNull(type);
    Objects.requireNonNull(actor);

    Map<String, Object> claims = new HashMap<>();
    claims.put(
        TokenClaims.TOKEN_VERSION_CLAIM_NAME,
        String.valueOf(TokenVersion.ONE.numericValue)); // Hardcode version 1 for now.
    claims.put(TokenClaims.TOKEN_TYPE_CLAIM_NAME, type.toString());
    claims.put(TokenClaims.ACTOR_TYPE_CLAIM_NAME, actor.getType());
    claims.put(TokenClaims.ACTOR_ID_CLAIM_NAME, actor.getId());
    return generateAccessToken(actor.getId(), claims, expiresInMs);
  }

  /**
   * Generates a JWT for a custom set of claims.
   *
   * <p>Note that the caller of this method is expected to authorize the action of generating a
   * token.
   */
  @Nonnull
  public String generateAccessToken(
      @Nonnull final String sub,
      @Nonnull final Map<String, Object> claims,
      @Nullable final Long expiresInMs) {
    Objects.requireNonNull(sub);
    Objects.requireNonNull(claims);
    final JwtBuilder builder =
        Jwts.builder().addClaims(claims).setId(UUID.randomUUID().toString()).setSubject(sub);

    if (expiresInMs != null) {
      builder.setExpiration(new Date(System.currentTimeMillis() + expiresInMs));
    }
    if (this.iss != null) {
      builder.setIssuer(this.iss);
    }
    byte[] apiKeySecretBytes = this.signingKey.getBytes(StandardCharsets.UTF_8);
    final Key signingKey = new SecretKeySpec(apiKeySecretBytes, this.signingAlgorithm.getJcaName());
    return builder.signWith(signingKey, this.signingAlgorithm).compact();
  }

  /**
   * Validates a JWT issued by this service.
   *
   * <p>Throws an {@link TokenException} in the case that the token cannot be verified.
   */
  @Nonnull
  public TokenClaims validateAccessToken(@Nonnull final String accessToken) throws TokenException {
    Objects.requireNonNull(accessToken);
    try {
      byte[] apiKeySecretBytes = this.signingKey.getBytes(StandardCharsets.UTF_8);
      final SecretKey key =
          new SecretKeySpec(apiKeySecretBytes, this.signingAlgorithm.getJcaName());
      final Jws<Claims> jws = Jwts.parser().verifyWith(key).build().parseSignedClaims(accessToken);
      validateTokenAlgorithm(jws.getHeader().getAlgorithm());
      final Claims claims = jws.getPayload();
      final String tokenVersion = claims.get(TokenClaims.TOKEN_VERSION_CLAIM_NAME, String.class);
      final String tokenType = claims.get(TokenClaims.TOKEN_TYPE_CLAIM_NAME, String.class);
      final String actorId = claims.get(TokenClaims.ACTOR_ID_CLAIM_NAME, String.class);
      final String actorType = claims.get(TokenClaims.ACTOR_TYPE_CLAIM_NAME, String.class);
      if (tokenType != null && actorId != null && actorType != null) {
        // Validate the actor is active before returning claims
        validateActor(actorId);

        return new TokenClaims(
            TokenVersion.fromNumericStringValue(tokenVersion),
            TokenType.valueOf(tokenType),
            ActorType.valueOf(actorType),
            actorId,
            claims.getExpiration() == null ? null : claims.getExpiration().getTime());
      }
    } catch (io.jsonwebtoken.ExpiredJwtException e) {
      throw new TokenExpiredException("Failed to validate DataHub token. Token has expired.", e);
    } catch (TokenException e) {
      throw e;
    } catch (Exception e) {
      throw new TokenException("Failed to validate DataHub token", e);
    }

    throw new TokenException(
        "Failed to validate DataHub token: Found malformed or missing 'actor' claim.");
  }

  /** Validates that the actor is active using the OperationContext's built-in validation */
  private void validateActor(@Nonnull final String actorId) throws TokenException {
    final AspectRetriever aspectRetriever;
    final Authentication authentication;
    try {
      final Actor actor = new Actor(ActorType.USER, actorId);
      // Fail a malformed actor id here, as an invalid token, before any store read.
      UrnUtils.getUrn(actor.toUrnStr());
      aspectRetriever = systemOperationContext.getAspectRetriever();
      authentication = new Authentication(actor, "");
    } catch (RuntimeException e) {
      throw new TokenException("Failed to validate actor status", e);
    }

    Optional<InactiveReason> inactiveReason;
    try {
      inactiveReason = inactiveReason(authentication, systemOperationContext, aspectRetriever);
      if (inactiveReason.filter(InactiveReason.NOT_FOUND::equals).isPresent()) {
        // A user created moments ago may not be visible to a replica or cached read yet, and a
        // token can be issued right after the create. Confirm against the primary store before
        // refusing a validly signed token for a user that does not exist.
        inactiveReason =
            inactiveReason(
                authentication,
                systemOperationContext.withReadPreference(ReadPreference.PRIMARY),
                aspectRetriever);
      }
    } catch (RuntimeException e) {
      if (TokenStoreFailures.isStoreUnavailable(e)) {
        // The actor's status could not be read, which says nothing about the token itself.
        throw new TokenStoreUnavailableException(
            "Failed to validate DataHub token: Unable to load actor status from store", e);
      }
      // Anything else (for example a corrupt status aspect) will not clear on retry.
      throw new TokenException("Failed to validate actor status", e);
    }
    if (inactiveReason.isPresent()) {
      if (inactiveReason.get() == InactiveReason.NOT_FOUND) {
        throw new ActorNotFoundException("Actor is not active");
      }
      throw new ActorNotActiveException("Actor is not active");
    }
  }

  /**
   * A new {@link ActorContext} per call: it memoizes its result, which a re-read must not reuse.
   */
  private static Optional<InactiveReason> inactiveReason(
      @Nonnull final Authentication authentication,
      @Nonnull final OperationContext opContext,
      @Nonnull final AspectRetriever aspectRetriever) {
    return ActorContext.builder()
        .authentication(authentication)
        .enforceExistenceEnabled(true)
        .build()
        .inactiveReason(opContext, aspectRetriever);
  }

  private void validateTokenAlgorithm(final String algorithm) throws TokenException {
    try {
      validateAlgorithm(algorithm);
    } catch (UnsupportedOperationException e) {
      throw new TokenException(
          String.format(
              "Failed to validate signing algorithm for provided JWT! Found %s", algorithm));
    }
  }

  private SignatureAlgorithm validateAlgorithm(final String algorithm) {
    if (!SUPPORTED_ALGORITHMS.contains(algorithm)) {
      throw new UnsupportedOperationException(
          String.format(
              "Failed to create Token Service. Unsupported algorithm %s provided", algorithm));
    }
    return SignatureAlgorithm.valueOf(algorithm);
  }
}
