package com.linkedin.metadata.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.Owner;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SearchTemplateServiceTest {

  private static final Urn USER = UrnUtils.getUrn("urn:li:corpuser:test");
  private static final Urn TEMPLATE = UrnUtils.getUrn("urn:li:searchTemplate:my-template");
  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.userContextNoSearchAuthorization(USER);

  @DataProvider(name = "types")
  public Object[][] types() {
    return new Object[][] {{SearchTemplateType.PERSONAL}, {SearchTemplateType.GLOBAL}};
  }

  @Test(dataProvider = "types")
  @SuppressWarnings("unchecked")
  public void testCreateWritesPropertiesAndOwnershipInOneBatch(SearchTemplateType type)
      throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    SearchTemplateService service = new SearchTemplateService(client);

    Urn urn = service.createSearchTemplate(OP_CONTEXT, type, body());

    ArgumentCaptor<List<MetadataChangeProposal>> batch = ArgumentCaptor.forClass(List.class);
    verify(client).batchIngestProposals(any(), batch.capture(), eq(false));
    verify(client, never()).ingestProposal(any(), any(), anyBoolean());

    assertEquals(urn.getEntityType(), Constants.SEARCH_TEMPLATE_ENTITY_NAME);
    UUID.fromString(urn.getId());

    assertEquals(batch.getValue().size(), 2);
    Map<String, MetadataChangeProposal> byAspect =
        Map.of(
            batch.getValue().get(0).getAspectName(), batch.getValue().get(0),
            batch.getValue().get(1).getAspectName(), batch.getValue().get(1));
    assertEquals(
        byAspect.keySet(),
        Set.of(Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, Constants.OWNERSHIP_ASPECT_NAME));
    byAspect.values().forEach(mcp -> assertEquals(mcp.getEntityUrn(), urn));

    SearchTemplateProperties written =
        aspect(
            byAspect.get(Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME),
            SearchTemplateProperties.class);
    assertEquals(written.getType(), type);
    assertEquals(written.getName(), "My template");
    assertFalse(SearchTemplateWriteRules.isSystem(written));

    Ownership ownership = aspect(byAspect.get(Constants.OWNERSHIP_ASPECT_NAME), Ownership.class);
    assertEquals(ownership.getOwners().size(), 1);
    Owner owner = ownership.getOwners().get(0);
    assertEquals(owner.getOwner(), USER);
    assertEquals(owner.getType(), OwnershipType.TECHNICAL_OWNER);
    assertEquals(
        owner.getTypeUrn(), UrnUtils.getUrn("urn:li:ownershipType:__system__technical_owner"));
  }

  @Test
  public void testCreateRejectsBodyWithOtherType() throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    SearchTemplateService service = new SearchTemplateService(client);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            service.createSearchTemplate(
                OP_CONTEXT,
                SearchTemplateType.PERSONAL,
                body().setType(SearchTemplateType.GLOBAL)));
    verify(client, never()).batchIngestProposals(any(), anyList(), anyBoolean());
  }

  @Test
  public void testUpdateKeepsStoredType() throws Exception {
    SystemEntityClient client = clientWithStored(stored(SearchTemplateType.PERSONAL));
    SearchTemplateService service = new SearchTemplateService(client);

    service.updateSearchTemplate(OP_CONTEXT, TEMPLATE, body().setName("Renamed"), null);

    SearchTemplateProperties written = writtenProperties(client);
    assertEquals(written.getType(), SearchTemplateType.PERSONAL);
    assertEquals(written.getName(), "Renamed");
  }

  @Test
  public void testUpdateAppliesNewType() throws Exception {
    SystemEntityClient client = clientWithStored(stored(SearchTemplateType.PERSONAL));
    SearchTemplateService service = new SearchTemplateService(client);

    service.updateSearchTemplate(OP_CONTEXT, TEMPLATE, body(), SearchTemplateType.GLOBAL);

    assertEquals(writtenProperties(client).getType(), SearchTemplateType.GLOBAL);
  }

  @Test
  public void testUpdateRejectsBodyTypeOtherThanResultingType() throws Exception {
    SystemEntityClient client = clientWithStored(stored(SearchTemplateType.PERSONAL));
    SearchTemplateService service = new SearchTemplateService(client);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            service.updateSearchTemplate(
                OP_CONTEXT, TEMPLATE, body().setType(SearchTemplateType.GLOBAL), null));
    verify(client, never()).ingestProposal(any(), any(), anyBoolean());
  }

  @Test
  public void testUpdateMissingTemplateThrows() throws Exception {
    SystemEntityClient client = clientWithStored(null);
    SearchTemplateService service = new SearchTemplateService(client);

    assertThrows(
        IllegalArgumentException.class,
        () -> service.updateSearchTemplate(OP_CONTEXT, TEMPLATE, body(), null));
    verify(client, never()).ingestProposal(any(), any(), anyBoolean());
  }

  private static SearchTemplateProperties body() {
    return new SearchTemplateProperties().setName("My template");
  }

  private static SearchTemplateProperties stored(SearchTemplateType type) {
    return new SearchTemplateProperties().setName("Stored").setType(type);
  }

  private static SystemEntityClient clientWithStored(SearchTemplateProperties stored)
      throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    if (stored != null) {
      aspects.put(
          Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME,
          new EnvelopedAspect().setValue(new Aspect(stored.data())));
    }
    when(client.getV2(
            any(OperationContext.class),
            eq(Constants.SEARCH_TEMPLATE_ENTITY_NAME),
            eq(TEMPLATE),
            eq(Set.of(Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME))))
        .thenReturn(
            new EntityResponse()
                .setUrn(TEMPLATE)
                .setEntityName(Constants.SEARCH_TEMPLATE_ENTITY_NAME)
                .setAspects(aspects));
    return client;
  }

  private static SearchTemplateProperties writtenProperties(SystemEntityClient client)
      throws Exception {
    ArgumentCaptor<MetadataChangeProposal> proposal =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    verify(client).ingestProposal(any(), proposal.capture(), eq(false));
    assertEquals(proposal.getValue().getEntityUrn(), TEMPLATE);
    assertEquals(
        proposal.getValue().getAspectName(), Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME);
    return aspect(proposal.getValue(), SearchTemplateProperties.class);
  }

  private static <T extends RecordTemplate> T aspect(MetadataChangeProposal mcp, Class<T> clazz) {
    return GenericRecordUtils.deserializeAspect(
        mcp.getAspect().getValue(), mcp.getAspect().getContentType(), clazz);
  }
}
