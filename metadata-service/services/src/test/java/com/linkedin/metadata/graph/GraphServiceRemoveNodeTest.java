package com.linkedin.metadata.graph;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import io.datahubproject.metadata.context.OperationContext;
import org.mockito.Answers;
import org.testng.annotations.Test;

public class GraphServiceRemoveNodeTest {

  @Test
  public void testRemoveNodeKeepingIncomingEdgesFallsBackToRemoveNode() {
    // Implementations that can't keep incoming edges remove the whole node, as before.
    GraphService graphService =
        mock(GraphService.class, withSettings().defaultAnswer(Answers.CALLS_REAL_METHODS));
    OperationContext opContext = mock(OperationContext.class);
    Urn urn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,petshop_db.store_east.pet_orders_stg,PROD)");

    graphService.removeNodeKeepingIncomingEdges(opContext, urn);

    verify(graphService).removeNode(opContext, urn);
  }
}
