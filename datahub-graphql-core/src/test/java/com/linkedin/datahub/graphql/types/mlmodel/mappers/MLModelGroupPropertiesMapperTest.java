package com.linkedin.datahub.graphql.types.mlmodel.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;

import com.linkedin.common.Edge;
import com.linkedin.common.EdgeArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.ml.metadata.MLModelGroupProperties;
import java.net.URISyntaxException;
import java.util.List;
import org.testng.annotations.Test;

public class MLModelGroupPropertiesMapperTest {

  @Test
  public void testMapMLModelGroupProperties() throws URISyntaxException {
    // Create backend ML Model Group Properties
    MLModelGroupProperties input = new MLModelGroupProperties();

    // Set description
    input.setDescription("a ml trust model group");

    // Set Name
    input.setName("ML trust model group");

    // Create URN
    Urn groupUrn =
        Urn.createFromString(
            "urn:li:mlModelGroup:(urn:li:dataPlatform:sagemaker,another-group,PROD)");

    // Map the properties
    com.linkedin.datahub.graphql.generated.MLModelGroupProperties result =
        MLModelGroupPropertiesMapper.map(null, input, groupUrn);

    // Verify mapped properties
    assertNotNull(result);
    assertEquals(result.getDescription(), "a ml trust model group");
    assertEquals(result.getName(), "ML trust model group");

    // Verify lineage info is null as in the mock data
    assertNotNull(result.getMlModelLineageInfo());
    assertNull(result.getMlModelLineageInfo().getTrainingJobs());
    assertNull(result.getMlModelLineageInfo().getDownstreamJobs());
  }

  @Test
  public void testMapWithMinimalProperties() throws URISyntaxException {
    // Create backend ML Model Group Properties with minimal information
    MLModelGroupProperties input = new MLModelGroupProperties();

    // Create URN
    Urn groupUrn =
        Urn.createFromString(
            "urn:li:mlModelGroup:(urn:li:dataPlatform:sagemaker,another-group,PROD)");

    // Map the properties
    com.linkedin.datahub.graphql.generated.MLModelGroupProperties result =
        MLModelGroupPropertiesMapper.map(null, input, groupUrn);

    // Verify basic mapping with minimal properties
    assertNotNull(result);
    assertNull(result.getDescription());

    // Verify lineage info is null
    assertNotNull(result.getMlModelLineageInfo());
    assertNull(result.getMlModelLineageInfo().getTrainingJobs());
    assertNull(result.getMlModelLineageInfo().getDownstreamJobs());
  }

  @Test
  public void testMapLineageFromEdgesAndDeprecatedFields() throws URISyntaxException {
    Urn trainJob = Urn.createFromString("urn:li:dataJob:(urn:li:dataFlow:(airflow,f,PROD),train)");
    Urn evalJob = Urn.createFromString("urn:li:dataJob:(urn:li:dataFlow:(airflow,f,PROD),eval)");
    Urn scoreRun = Urn.createFromString("urn:li:dataProcessInstance:score");
    Urn predictJob =
        Urn.createFromString("urn:li:dataJob:(urn:li:dataFlow:(airflow,f,PROD),predict)");
    MLModelGroupProperties input = new MLModelGroupProperties();
    input.setTrainingJobs(new UrnArray(trainJob));
    input.setTrainingJobEdges(
        new EdgeArray(
            new Edge().setDestinationUrn(trainJob), new Edge().setDestinationUrn(evalJob)));
    input.setDownstreamJobs(new UrnArray(predictJob));
    input.setDownstreamJobEdges(new EdgeArray(new Edge().setDestinationUrn(scoreRun)));
    Urn groupUrn =
        Urn.createFromString("urn:li:mlModelGroup:(urn:li:dataPlatform:mlflow,edgegroup,PROD)");

    com.linkedin.datahub.graphql.generated.MLModelGroupProperties result =
        MLModelGroupPropertiesMapper.map(null, input, groupUrn);

    assertEquals(
        result.getMlModelLineageInfo().getTrainingJobs(),
        List.of(trainJob.toString(), evalJob.toString()));
    assertEquals(
        result.getMlModelLineageInfo().getDownstreamJobs(),
        List.of(predictJob.toString(), scoreRun.toString()));
  }
}
