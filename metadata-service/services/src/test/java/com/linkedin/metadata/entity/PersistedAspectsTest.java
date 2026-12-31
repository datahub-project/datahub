package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.DATASET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.entity.EntityResponse;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.utils.AuditStampUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class PersistedAspectsTest {

  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,persisted,PROD)");
  private static final Urn OTHER_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,other,PROD)");
  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final AuditStamp AUDIT_STAMP = AuditStampUtils.createDefaultAuditStamp();

  private static IngestResult committed(Urn urn, String aspectName, RecordTemplate stored) {
    return IngestResult.builder()
        .urn(urn)
        .request(request(urn, aspectName, stored))
        .result(
            UpdateAspectResult.builder().urn(urn).newValue(stored).auditStamp(AUDIT_STAMP).build())
        .sqlCommitted(true)
        .build();
  }

  private static ChangeMCP request(Urn urn, String aspectName, RecordTemplate proposed) {
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName(aspectName)
        .recordTemplate(proposed)
        .auditStamp(AUDIT_STAMP)
        .build(OP_CONTEXT.getAspectRetriever());
  }

  @Test
  public void testReportsTheStoredValueNotTheProposedOne() {
    IngestResult result =
        IngestResult.builder()
            .urn(DATASET)
            .request(request(DATASET, STATUS_ASPECT_NAME, new Status().setRemoved(false)))
            .result(
                UpdateAspectResult.builder()
                    .urn(DATASET)
                    .newValue(new Status().setRemoved(true))
                    .auditStamp(AUDIT_STAMP)
                    .build())
            .sqlCommitted(true)
            .build();

    Map<Urn, EntityResponse> written = PersistedAspects.fromIngestResults(List.of(result));

    assertEquals(written.keySet(), java.util.Set.of(DATASET));
    assertEquals(written.get(DATASET).getEntityName(), "dataset");
    Status stored =
        new Status(written.get(DATASET).getAspects().get(STATUS_ASPECT_NAME).getValue().data());
    assertTrue(stored.isRemoved());
  }

  @Test
  public void testMergesAspectsOfOneEntityIntoOneResponse() {
    Map<Urn, EntityResponse> written =
        PersistedAspects.fromIngestResults(
            List.of(
                committed(DATASET, STATUS_ASPECT_NAME, new Status().setRemoved(false)),
                committed(
                    DATASET,
                    DATASET_PROPERTIES_ASPECT_NAME,
                    new DatasetProperties().setName("name")),
                committed(OTHER_DATASET, STATUS_ASPECT_NAME, new Status().setRemoved(false))));

    assertEquals(written.keySet(), java.util.Set.of(DATASET, OTHER_DATASET));
    assertEquals(
        written.get(DATASET).getAspects().keySet(),
        java.util.Set.of(STATUS_ASPECT_NAME, DATASET_PROPERTIES_ASPECT_NAME));
  }

  @Test
  public void testSkipsResultsThatWereNotCommittedToSql() {
    IngestResult timeseriesLike =
        committed(DATASET, STATUS_ASPECT_NAME, new Status().setRemoved(false)).toBuilder()
            .sqlCommitted(false)
            .build();

    assertTrue(PersistedAspects.fromIngestResults(List.of(timeseriesLike)).isEmpty());
  }

  @Test
  public void testSkipsCommittedResultsWithoutAValue() {
    IngestResult withoutResult =
        IngestResult.builder()
            .urn(DATASET)
            .request(request(DATASET, STATUS_ASPECT_NAME, new Status().setRemoved(false)))
            .sqlCommitted(true)
            .build();
    IngestResult withoutNewValue =
        IngestResult.builder()
            .urn(OTHER_DATASET)
            .request(request(OTHER_DATASET, STATUS_ASPECT_NAME, new Status().setRemoved(false)))
            .result(UpdateAspectResult.builder().urn(OTHER_DATASET).auditStamp(AUDIT_STAMP).build())
            .sqlCommitted(true)
            .build();

    assertTrue(
        PersistedAspects.fromIngestResults(List.of(withoutResult, withoutNewValue)).isEmpty());
  }
}
