package com.datahub.authorization;

import static org.testng.Assert.assertEquals;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.connectionregistry.ConnectionClaim;
import java.util.List;
import org.testng.annotations.Test;

public class ConnectionReadAccessTest {

  private static final Urn TARGET = UrnUtils.getUrn("urn:li:dataPlatformConnection:target");
  private static final Urn ALIAS = UrnUtils.getUrn("urn:li:dataPlatformConnection:alias");

  private static ConnectionClaim claim(Urn urn, Urn aliasOf) {
    return ConnectionClaim.builder()
        .urn(urn)
        .platform("postgres")
        .instance("pg_core")
        .claimedBy(List.of())
        .aliasOf(aliasOf)
        .build();
  }

  @Test
  public void testAnAliasIsReadableOnlyWithTheClaimItResolvesThrough() {
    // A resolved alias carries its target's instance and claimants, so reading it is reading the
    // target.
    ConnectionClaim target = claim(TARGET, null);
    ConnectionClaim alias = claim(ALIAS, TARGET);
    List<ConnectionClaim> claims = List.of(target, alias);

    assertEquals(ConnectionReadAccess.readableBy(claims, urns -> true), claims);
    assertEquals(
        ConnectionReadAccess.readableBy(claims, urns -> List.of(ALIAS).containsAll(urns)),
        List.<ConnectionClaim>of());
    assertEquals(
        ConnectionReadAccess.readableBy(claims, urns -> List.of(TARGET).containsAll(urns)),
        List.of(target));
  }
}
