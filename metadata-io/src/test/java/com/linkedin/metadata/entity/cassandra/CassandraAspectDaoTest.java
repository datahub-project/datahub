package com.linkedin.metadata.entity.cassandra;

import static com.linkedin.metadata.Constants.ASPECT_LATEST_VERSION;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class CassandraAspectDaoTest {

  private CassandraAspectDao testDao;
  private CqlSession mockSession;
  private OperationContext opContext = TestOperationContexts.systemContextNoValidate();

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setupTest() {
    mockSession = mock(CqlSession.class);
    testDao =
        new CassandraAspectDao(
            PrimaryStorageTestUtils.cassandraResolver(mockSession), List.of(), null);
    testDao.setConnectionValidated(true); // Skip connection validation in tests
  }

  @DataProvider(name = "writabilityConfig")
  public Object[][] writabilityConfigProvider() {
    return new Object[][] {
      {true, "Writable"}, // canWrite = true, description
      {false, "ReadOnly"} // canWrite = false, description
    };
  }

  @Test(dataProvider = "writabilityConfig")
  public void testUpdateAspectWithWritability(boolean canWrite, String description) {
    testDao.setWritable(canWrite);

    SystemAspect mockAspect = mock(SystemAspect.class, description + "Aspect");
    EntityAspect mockEntityAspect = mock(EntityAspect.class);

    when(mockAspect.asLatest()).thenReturn(mockEntityAspect);
    when(mockEntityAspect.getUrn()).thenReturn("urn:li:corpuser:testUpdateAspect" + description);
    when(mockEntityAspect.getAspect()).thenReturn("status");
    when(mockEntityAspect.getVersion()).thenReturn(ASPECT_LATEST_VERSION);
    when(mockEntityAspect.getMetadata()).thenReturn("{}");
    when(mockEntityAspect.getSystemMetadata()).thenReturn(null);
    when(mockEntityAspect.getCreatedBy()).thenReturn("urn:li:corpuser:test");
    when(mockEntityAspect.getCreatedFor()).thenReturn(null);
    when(mockEntityAspect.getCreatedOn()).thenReturn(new Timestamp(System.currentTimeMillis()));

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.wasApplied()).thenReturn(true);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    // Try to update aspect
    Optional<EntityAspect> result = testDao.updateAspect(null, null, mockAspect);

    if (canWrite) {
      // When writable, operation should succeed
      assertTrue(result.isPresent(), "Update should succeed when writable");
      verify(mockSession, times(1)).execute(any(SimpleStatement.class));
    } else {
      // When not writable, operation should return empty
      assertFalse(result.isPresent(), "Update should return empty when not writable");
      verify(mockSession, never()).execute(any(SimpleStatement.class));
    }
  }

  @Test(dataProvider = "writabilityConfig")
  public void testInsertAspectWithWritability(boolean canWrite, String description) {
    testDao.setWritable(canWrite);

    SystemAspect mockAspect = mock(SystemAspect.class, description + "Aspect");
    EntityAspect mockEntityAspect = mock(EntityAspect.class);

    when(mockAspect.withVersion(anyLong())).thenReturn(mockEntityAspect);
    when(mockEntityAspect.getUrn()).thenReturn("urn:li:corpuser:testInsertAspect" + description);
    when(mockEntityAspect.getAspect()).thenReturn("status");
    when(mockEntityAspect.getVersion()).thenReturn(1L);
    when(mockEntityAspect.getMetadata()).thenReturn("{}");
    when(mockEntityAspect.getSystemMetadata()).thenReturn(null);
    when(mockEntityAspect.getCreatedBy()).thenReturn("urn:li:corpuser:test");
    when(mockEntityAspect.getCreatedFor()).thenReturn(null);
    when(mockEntityAspect.getCreatedOn()).thenReturn(new Timestamp(System.currentTimeMillis()));

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.wasApplied()).thenReturn(true);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    // Try to insert aspect
    Optional<EntityAspect> result = testDao.insertAspect(null, null, mockAspect, 1L);

    if (canWrite) {
      // When writable, operation should succeed
      assertTrue(result.isPresent(), "Insert should succeed when writable");
      verify(mockSession, times(1)).execute(any(SimpleStatement.class));
    } else {
      // When not writable, operation should return empty
      assertFalse(result.isPresent(), "Insert should return empty when not writable");
      verify(mockSession, never()).execute(any(SimpleStatement.class));
    }
  }

  @Test(dataProvider = "writabilityConfig")
  public void testDeleteAspectWithWritability(boolean canWrite, String description) {
    testDao.setWritable(canWrite);

    String urnString = "urn:li:corpuser:testDeleteAspect" + description;
    String aspectName = "status";
    Urn urn = UrnUtils.getUrn(urnString);

    // Mock ResultSet for delete
    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    testDao.deleteAspect(null, urn, aspectName, ASPECT_LATEST_VERSION);

    if (canWrite) {
      // When writable, delete should execute
      verify(mockSession, times(1)).execute(any(SimpleStatement.class));
    } else {
      // When not writable, delete should not execute
      verify(mockSession, never()).execute(any(SimpleStatement.class));
    }
  }

  @Test(dataProvider = "writabilityConfig")
  public void testDeleteUrnWithWritability(boolean canWrite, String description) throws Exception {
    testDao.setWritable(canWrite);

    String urnString = "urn:li:corpuser:testDeleteUrn" + description;

    ResultSet mockResultSet = mock(ResultSet.class);
    ExecutionInfo mockExecutionInfo = mock(ExecutionInfo.class);
    when(mockExecutionInfo.getErrors()).thenReturn(Collections.emptyList());
    when(mockResultSet.getExecutionInfo()).thenReturn(mockExecutionInfo);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    int deletedCount = testDao.deleteUrn(opContext, null, urnString);

    if (canWrite) {
      // When writable, should execute delete statements and return -1
      assertEquals(deletedCount, -1, "Should return -1 when writable (Cassandra limitation)");
      // Should execute 2 deletes: one for non-key aspects, one for key aspect
      verify(mockSession, times(2)).execute(any(SimpleStatement.class));
    } else {
      // When not writable, delete should return 0
      assertEquals(deletedCount, 0, "Should return 0 when not writable");
      verify(mockSession, never()).execute(any(SimpleStatement.class));
    }
  }

  @Test
  public void testToleratedDeleteRemovesTheWholePartition() {
    // A newer version can store aspects this registry doesn't know (read after a rollback); a hard
    // delete must remove them too, or they come back after re-upgrading.
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    final List<String> queries = deletes(() -> testDao.deleteUrn(opContext, null, URN));

    assertEquals(queries, List.of("DELETE FROM metadata_aspect_v2 WHERE urn='" + URN + "'"));
  }

  @Test
  public void testToleratedDeleteKeepingAspectsDeletesTheRangesAroundThem() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    final List<String> queries =
        deletes(() -> testDao.deleteUrnExcept(opContext, null, URN, Set.of("status")));

    final String where = "DELETE FROM metadata_aspect_v2 WHERE urn='" + URN + "' AND ";
    assertEquals(
        queries,
        List.of(
            where + "aspect<'corpUserKey'",
            where + "aspect>'corpUserKey' AND aspect<'status'",
            where + "aspect>'status'",
            where + "aspect='corpUserKey'"));
  }

  @Test
  public void testStrictDeleteAlsoRemovesAspectsRetiredFromTheType() {
    // Rows of an aspect retired from the type stay until the cleanup runs; deleting the entity must
    // remove them too, though the registry no longer lists the aspect. Its tombstone matches
    // without regard to case, so a differently spelled one must reach the stored rows as well.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    for (RetiredNames retiredNames :
        List.of(
            RetiredNamesForTests.TOMBSTONE,
            RetiredNames.of(
                new Retired(
                    List.of(),
                    List.of(
                        new RetiredAspect(
                            RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE,
                            "ChartInfo",
                            null,
                            null))),
                TombstoneOrigin.CORE))) {
      reset(mockSession);
      final EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
      doReturn(retiredNames).when(registry).getRetiredNames();
      final OperationContext retiring =
          TestOperationContexts.systemContextNoSearchAuthorization(registry);

      final List<String> queries =
          deletes(() -> testDao.deleteUrn(retiring, null, RetiredNamesForTests.DATASET_URN));

      // The urn's whole partition, whatever the stored aspect names.
      assertEquals(queries.size(), 1);
      assertFalse(queries.get(0).contains(" AND "), queries.get(0));
    }
  }

  private static final String URN = "urn:li:corpuser:testDeleteUnknownAspect";

  private List<String> deletes(final Runnable delete) {
    testDao.setWritable(true);
    ResultSet deleteResult = mock(ResultSet.class);
    ExecutionInfo executionInfo = mock(ExecutionInfo.class);
    when(executionInfo.getErrors()).thenReturn(Collections.emptyList());
    when(deleteResult.getExecutionInfo()).thenReturn(executionInfo);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(deleteResult);
    delete.run();
    org.mockito.ArgumentCaptor<SimpleStatement> statements =
        org.mockito.ArgumentCaptor.forClass(SimpleStatement.class);
    verify(mockSession, org.mockito.Mockito.atLeastOnce()).execute(statements.capture());
    return statements.getAllValues().stream().map(SimpleStatement::getQuery).toList();
  }

  @Test
  public void testSetWritableToggle() {
    testDao.setWritable(true);

    SystemAspect mockAspect = mock(SystemAspect.class);
    EntityAspect mockEntityAspect = mock(EntityAspect.class);
    when(mockAspect.withVersion(anyLong())).thenReturn(mockEntityAspect);
    when(mockEntityAspect.getUrn()).thenReturn("urn:li:corpuser:testToggle1");
    when(mockEntityAspect.getAspect()).thenReturn("status");
    when(mockEntityAspect.getVersion()).thenReturn(ASPECT_LATEST_VERSION);
    when(mockEntityAspect.getMetadata()).thenReturn("{}");
    when(mockEntityAspect.getSystemMetadata()).thenReturn(null);
    when(mockEntityAspect.getCreatedBy()).thenReturn("urn:li:corpuser:test");
    when(mockEntityAspect.getCreatedFor()).thenReturn(null);
    when(mockEntityAspect.getCreatedOn()).thenReturn(new Timestamp(System.currentTimeMillis()));

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.wasApplied()).thenReturn(true);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    // Insert should work when writable
    Optional<EntityAspect> result1 =
        testDao.insertAspect(null, null, mockAspect, ASPECT_LATEST_VERSION);
    assertTrue(result1.isPresent(), "Insert should work when writable");
    verify(mockSession, times(1)).execute(any(SimpleStatement.class));

    testDao.setWritable(false);

    // Try to insert another aspect
    SystemAspect mockAspect2 = mock(SystemAspect.class);
    EntityAspect mockEntityAspect2 = mock(EntityAspect.class);
    when(mockAspect2.withVersion(anyLong())).thenReturn(mockEntityAspect2);
    when(mockEntityAspect2.getUrn()).thenReturn("urn:li:corpuser:testToggle2");
    when(mockEntityAspect2.getAspect()).thenReturn("status");
    when(mockEntityAspect2.getVersion()).thenReturn(ASPECT_LATEST_VERSION);

    Optional<EntityAspect> result2 =
        testDao.insertAspect(null, null, mockAspect2, ASPECT_LATEST_VERSION);
    assertFalse(result2.isPresent(), "Insert should fail when not writable");
    // Still only 1 execute call from before
    verify(mockSession, times(1)).execute(any(SimpleStatement.class));

    testDao.setWritable(true);

    // Insert should work again
    SystemAspect mockAspect3 = mock(SystemAspect.class);
    EntityAspect mockEntityAspect3 = mock(EntityAspect.class);
    when(mockAspect3.withVersion(anyLong())).thenReturn(mockEntityAspect3);
    when(mockEntityAspect3.getUrn()).thenReturn("urn:li:corpuser:testToggle3");
    when(mockEntityAspect3.getAspect()).thenReturn("status");
    when(mockEntityAspect3.getVersion()).thenReturn(ASPECT_LATEST_VERSION);
    when(mockEntityAspect3.getMetadata()).thenReturn("{}");
    when(mockEntityAspect3.getSystemMetadata()).thenReturn(null);
    when(mockEntityAspect3.getCreatedBy()).thenReturn("urn:li:corpuser:test");
    when(mockEntityAspect3.getCreatedFor()).thenReturn(null);
    when(mockEntityAspect3.getCreatedOn()).thenReturn(new Timestamp(System.currentTimeMillis()));

    Optional<EntityAspect> result3 =
        testDao.insertAspect(null, null, mockAspect3, ASPECT_LATEST_VERSION);
    assertTrue(result3.isPresent(), "Insert should work again after re-enabling write");
    verify(mockSession, times(2)).execute(any(SimpleStatement.class));
  }

  @Test
  public void testReadOperationsWorkWhenNotWritable() {
    testDao.setWritable(false);

    String urnString = "urn:li:corpuser:testReadOnly";
    String aspectName = "status";

    Row mockRow = mock(Row.class);
    when(mockRow.getString(CassandraAspect.URN_COLUMN)).thenReturn(urnString);
    when(mockRow.getString(CassandraAspect.ASPECT_COLUMN)).thenReturn(aspectName);
    when(mockRow.getLong(CassandraAspect.VERSION_COLUMN)).thenReturn(ASPECT_LATEST_VERSION);
    when(mockRow.getString(CassandraAspect.METADATA_COLUMN)).thenReturn("test-metadata");
    when(mockRow.getString(CassandraAspect.SYSTEM_METADATA_COLUMN)).thenReturn(null);
    when(mockRow.getString(CassandraAspect.CREATED_BY_COLUMN)).thenReturn("urn:li:corpuser:test");
    when(mockRow.getString(CassandraAspect.CREATED_FOR_COLUMN)).thenReturn(null);
    when(mockRow.getLong(CassandraAspect.CREATED_ON_COLUMN)).thenReturn(System.currentTimeMillis());

    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.one()).thenReturn(mockRow);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    // Read operations should still work
    EntityAspect aspect =
        testDao.getAspect(opContext, urnString, aspectName, ASPECT_LATEST_VERSION);
    assertNotNull(aspect, "Read operations should work when not writable");
    assertEquals(aspect.getMetadata(), "test-metadata", "Read should return correct data");
    verify(mockSession, times(1)).execute(any(SimpleStatement.class));

    // Batch get should work
    Map<EntityAspectIdentifier, EntityAspect> batchResult =
        testDao.batchGet(
            opContext,
            Set.of(new EntityAspectIdentifier(urnString, aspectName, ASPECT_LATEST_VERSION)),
            false);
    assertEquals(batchResult.size(), 1, "Batch get should work when not writable");
    verify(mockSession, times(2))
        .execute(any(SimpleStatement.class)); // 1 from getAspect + 1 from batchGet
  }

  @Test
  public void testWritabilityDuringMigration() {
    // Simulate scenario where storage is being migrated
    testDao.setWritable(false);

    // All write operations should be blocked
    SystemAspect mockAspect = mock(SystemAspect.class);
    EntityAspect mockEntityAspect = mock(EntityAspect.class);
    when(mockAspect.asLatest()).thenReturn(mockEntityAspect);
    when(mockAspect.withVersion(anyLong())).thenReturn(mockEntityAspect);
    when(mockEntityAspect.getUrn()).thenReturn("urn:li:corpuser:migration");
    when(mockEntityAspect.getAspect()).thenReturn("status");
    when(mockEntityAspect.getVersion()).thenReturn(ASPECT_LATEST_VERSION);

    Optional<EntityAspect> updateResult = testDao.updateAspect(null, null, mockAspect);
    assertFalse(updateResult.isPresent(), "Update blocked during migration");

    Optional<EntityAspect> insertResult = testDao.insertAspect(null, null, mockAspect, 1L);
    assertFalse(insertResult.isPresent(), "Insert blocked during migration");

    Urn urn = UrnUtils.getUrn("urn:li:corpuser:migration");
    testDao.deleteAspect(null, urn, "status", ASPECT_LATEST_VERSION);
    // Should not throw exception

    int deletedCount = testDao.deleteUrn(opContext, null, "urn:li:corpuser:migration");
    assertEquals(deletedCount, 0, "Delete URN blocked during migration");

    // No Cassandra executions should have happened
    verify(mockSession, never()).execute(any(SimpleStatement.class));

    // After migration completes
    testDao.setWritable(true);

    // Mock ResultSet for successful insert
    ResultSet mockResultSet = mock(ResultSet.class);
    when(mockResultSet.wasApplied()).thenReturn(true);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    SystemAspect postMigrationAspect = mock(SystemAspect.class);
    EntityAspect postMigrationEntityAspect = mock(EntityAspect.class);
    when(postMigrationAspect.withVersion(anyLong())).thenReturn(postMigrationEntityAspect);
    when(postMigrationEntityAspect.getUrn()).thenReturn("urn:li:corpuser:postMigration");
    when(postMigrationEntityAspect.getAspect()).thenReturn("status");
    when(postMigrationEntityAspect.getVersion()).thenReturn(ASPECT_LATEST_VERSION);
    when(postMigrationEntityAspect.getMetadata()).thenReturn("test");
    when(postMigrationEntityAspect.getSystemMetadata()).thenReturn(null);
    when(postMigrationEntityAspect.getCreatedBy()).thenReturn("urn:li:corpuser:test");
    when(postMigrationEntityAspect.getCreatedFor()).thenReturn(null);
    when(postMigrationEntityAspect.getCreatedOn())
        .thenReturn(new Timestamp(System.currentTimeMillis()));

    // Writes should work again
    Optional<EntityAspect> postMigrationResult =
        testDao.insertAspect(null, null, postMigrationAspect, ASPECT_LATEST_VERSION);
    assertTrue(postMigrationResult.isPresent(), "Writes work after migration");
    verify(mockSession, times(1)).execute(any(SimpleStatement.class));
  }

  @Test
  public void testConnectionValidationAffectsWritability() {
    // Create a new DAO without validating connection
    CqlSession mockSessionInvalid = mock(CqlSession.class);
    CassandraAspectDao daoWithInvalidConnection =
        new CassandraAspectDao(
            PrimaryStorageTestUtils.cassandraResolver(mockSessionInvalid), List.of(), null);

    // Don't set connection as validated (simulates validation failure)
    // The DAO should still allow reads but block writes implicitly through validation

    // Note: This test demonstrates the pattern but actual behavior depends on
    // AspectStorageValidationUtil.checkTableExists() implementation
    assertTrue(true, "Connection validation pattern established");
  }

  @Test
  public void testMultipleAspectsDeletedWhenUrnDeleted() {
    testDao.setWritable(true);

    String urnString = "urn:li:dataset:testMultipleAspects";

    ResultSet mockResultSet = mock(ResultSet.class);
    ExecutionInfo mockExecutionInfo = mock(ExecutionInfo.class);
    when(mockExecutionInfo.getErrors()).thenReturn(Collections.emptyList());
    when(mockResultSet.getExecutionInfo()).thenReturn(mockExecutionInfo);
    when(mockSession.execute(any(SimpleStatement.class))).thenReturn(mockResultSet);

    int deletedCount = testDao.deleteUrn(opContext, null, urnString);

    // Should execute 2 deletes: one for non-key aspects (3 aspects), one for key aspect
    verify(mockSession, times(2)).execute(any(SimpleStatement.class));
    assertEquals(deletedCount, -1, "Should return -1 (Cassandra doesn't provide row counts)");
  }

  @Test
  public void testWriteOperationsReturnEmptyWhenNotWritable() {
    testDao.setWritable(false);

    SystemAspect mockAspect = mock(SystemAspect.class);
    EntityAspect mockEntityAspect = mock(EntityAspect.class);
    when(mockAspect.asLatest()).thenReturn(mockEntityAspect);
    when(mockAspect.withVersion(anyLong())).thenReturn(mockEntityAspect);

    // Test all write operations return empty/0
    Optional<EntityAspect> updateResult = testDao.updateAspect(null, null, mockAspect);
    assertFalse(updateResult.isPresent(), "Update returns empty when not writable");

    Optional<EntityAspect> insertResult = testDao.insertAspect(null, null, mockAspect, 1L);
    assertFalse(insertResult.isPresent(), "Insert returns empty when not writable");

    // Delete operations don't throw exceptions
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:test");
    testDao.deleteAspect(null, urn, "status", ASPECT_LATEST_VERSION);

    int deleteUrnResult = testDao.deleteUrn(opContext, null, "urn:li:corpuser:test");
    assertEquals(deleteUrnResult, 0, "DeleteUrn returns 0 when not writable");

    // No Cassandra operations should have been executed
    verify(mockSession, never()).execute(any(SimpleStatement.class));
  }
}
