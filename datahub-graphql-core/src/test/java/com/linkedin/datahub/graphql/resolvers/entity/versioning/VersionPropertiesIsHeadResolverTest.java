package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.VersionSet;
import com.linkedin.datahub.graphql.generated.VersionTag;
import com.linkedin.datahub.graphql.loaders.VersionSetPropertiesBatchLoader;
import com.linkedin.datahub.graphql.types.versioning.EntityVersionProperties;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderFactory;
import org.dataloader.DataLoaderRegistry;
import org.testng.annotations.Test;

public class VersionPropertiesIsHeadResolverTest {

  private static final Urn SET_URN = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");
  private static final Urn LIVE_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events,PROD)");
  private static final Urn OTHER_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.other,PROD)");

  private static boolean isHead(
      final Urn entityUrn, final String label, final VersionSetProperties set) throws Exception {
    final VersionTag tag = new VersionTag();
    tag.setVersionTag(label);
    final EntityVersionProperties source = new EntityVersionProperties(entityUrn);
    source.setVersion(tag);
    source.setVersionSet(
        VersionSet.builder().setUrn(SET_URN.toString()).setType(EntityType.VERSION_SET).build());

    final DataLoader<Urn, VersionSetProperties> loader =
        DataLoaderFactory.newDataLoader(
            (List<Urn> keys) ->
                CompletableFuture.completedFuture(
                    keys.stream().map(key -> set).collect(Collectors.toList())));
    final DataLoaderRegistry registry = new DataLoaderRegistry();
    registry.register(VersionSetPropertiesBatchLoader.LOADER_NAME, loader);
    final DataFetchingEnvironment env = mock(DataFetchingEnvironment.class);
    when(env.getSource()).thenReturn(source);
    when(env.getDataLoaderRegistry()).thenReturn(registry);

    final CompletableFuture<Boolean> result = new VersionPropertiesIsHeadResolver().get(env);
    loader.dispatch();
    return result.get();
  }

  private static VersionSetProperties setWithHead(final Urn head) {
    return new VersionSetProperties()
        .setLatest(head)
        .setHead(head)
        .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
  }

  @Test
  public void testEntityTheSetNamesAsHeadIsHead() throws Exception {
    assertTrue(isHead(LIVE_URN, VersionSnapshotMarker.HEAD_LABEL, setWithHead(LIVE_URN)));
  }

  @Test
  public void testHeadLabelIsNotHeadWhenTheSetNamesAnotherEntity() throws Exception {
    assertFalse(isHead(LIVE_URN, VersionSnapshotMarker.HEAD_LABEL, setWithHead(OTHER_URN)));
  }

  @Test
  public void testHeadLabelInASetWithoutAHeadIsNotHead() throws Exception {
    final VersionSetProperties ordinary =
        new VersionSetProperties()
            .setLatest(LIVE_URN)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);

    assertFalse(isHead(LIVE_URN, VersionSnapshotMarker.HEAD_LABEL, ordinary));
  }

  @Test
  public void testVersionSetIsNotLoadedForAnyOtherLabel() throws Exception {
    final VersionTag tag = new VersionTag();
    tag.setVersionTag("1.2.0");
    final EntityVersionProperties source = new EntityVersionProperties(LIVE_URN);
    source.setVersion(tag);
    final DataFetchingEnvironment env = mock(DataFetchingEnvironment.class);
    when(env.getSource()).thenReturn(source);

    assertFalse(new VersionPropertiesIsHeadResolver().get(env).get());
    verify(env, never()).getDataLoaderRegistry();
  }
}
