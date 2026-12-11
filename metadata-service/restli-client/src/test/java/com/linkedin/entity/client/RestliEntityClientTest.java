package com.linkedin.entity.client;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import com.linkedin.aspect.IngestProposalBatchResponse;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EntityResponseArray;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.parseq.retry.backoff.ConstantBackoff;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.restli.client.Client;
import com.linkedin.restli.client.Request;
import com.linkedin.restli.client.Response;
import com.linkedin.restli.client.ResponseFuture;
import com.linkedin.restli.client.RestLiResponseException;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.Test;

public class RestliEntityClientTest {
  private static final String RETURNING_WRITTEN_ACTION = "ingestProposalBatchReturningWritten";
  private static final Urn URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,a,PROD)");

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private static RestliEntityClient client(Client restliClient) {
    return new RestliEntityClient(
        restliClient,
        EntityClientConfig.builder()
            .backoffPolicy(new ConstantBackoff(0))
            .retryCount(0)
            .batchIngestSize(1)
            .build(),
        null);
  }

  private static MetadataChangeProposal proposal(String aspectName) {
    return new MetadataChangeProposal()
        .setEntityType(URN.getEntityType())
        .setEntityUrn(URN)
        .setAspectName(aspectName)
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
  }

  private static EntityResponse written(String aspectName) {
    return new EntityResponse()
        .setUrn(URN)
        .setEntityName(URN.getEntityType())
        .setAspects(
            new EnvelopedAspectMap(
                Map.of(
                    aspectName,
                    new EnvelopedAspect()
                        .setName(aspectName)
                        .setValue(new Aspect(new DataMap())))));
  }

  @SuppressWarnings("unchecked")
  private static <T> ResponseFuture<T> responding(T entity) throws RemoteInvocationException {
    final Response<T> response = mock(Response.class);
    when(response.getEntity()).thenReturn(entity);
    final ResponseFuture<T> future = mock(ResponseFuture.class);
    when(future.getResponse()).thenReturn(response);
    return future;
  }

  @SuppressWarnings("unchecked")
  private static <T> ResponseFuture<T> failing() throws RemoteInvocationException {
    final RestLiResponseException error = mock(RestLiResponseException.class);
    final ResponseFuture<T> future = mock(ResponseFuture.class);
    when(future.getResponse()).thenThrow(error);
    return future;
  }

  @Test
  public void testPersistedAspectsAreCollectedAcrossBatches() throws Exception {
    final Client restliClient = mock(Client.class);
    final AtomicInteger batches = new AtomicInteger();
    when(restliClient.sendRequest(any(Request.class)))
        .thenAnswer(
            invocation -> {
              assertEquals(
                  ((Request<?>) invocation.getArgument(0)).getMethodName(),
                  RETURNING_WRITTEN_ACTION);
              final String aspectName = batches.getAndIncrement() == 0 ? "status" : "ownership";
              return responding(
                  new IngestProposalBatchResponse()
                      .setWritten(new EntityResponseArray(List.of(written(aspectName)))));
            });

    final Map<Urn, EntityResponse> persisted =
        client(restliClient)
            .batchIngestProposalsReturningWritten(
                opContext, List.of(proposal(STATUS_ASPECT_NAME), proposal("ownership")));

    assertEquals(batches.get(), 2);
    assertEquals(persisted.keySet(), Set.of(URN));
    assertEquals(persisted.get(URN).getAspects().keySet(), Set.of("status", "ownership"));
  }

  @Test
  public void testWriteFailuresPropagate() throws Exception {
    final Client restliClient = mock(Client.class);
    when(restliClient.sendRequest(any(Request.class))).thenAnswer(invocation -> failing());

    expectThrows(
        RuntimeException.class,
        () ->
            client(restliClient)
                .batchIngestProposalsReturningWritten(
                    opContext, List.of(proposal(STATUS_ASPECT_NAME))));
  }
}
