package com.linkedin.datahub.graphql.resolvers.dataproduct;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.DataProduct;
import com.linkedin.datahub.graphql.generated.UpdateDataProductInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteTestUtils;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.service.DataProductService;
import graphql.schema.DataFetchingEnvironment;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.testng.annotations.Test;

public class UpdateDataProductResolverTest {

  private static final Urn DATA_PRODUCT_URN = UrnUtils.getUrn("urn:li:dataProduct:product");

  @Test
  public void testResponseIsBuiltFromThePrimaryReadBackAfterTheWrite() throws Exception {
    DataProductService dataProductService = committedUpdate();
    when(dataProductService.getDataProductEntityResponse(any(), eq(DATA_PRODUCT_URN)))
        .thenReturn(
            ReadAfterWriteTestUtils.response(
                DATA_PRODUCT_URN,
                Map.of(
                    Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
                    new DataProductProperties().setName("Updated Product"))));

    DataProduct result =
        new UpdateDataProductResolver(dataProductService, mock(EntityClient.class))
            .get(environment())
            .join();

    assertEquals(result.getProperties().getName(), "Updated Product");
  }

  @Test
  public void testCommittedUpdateWithEmptyReadBackFailsAsSavedButUnreadable() throws Exception {
    DataProductService dataProductService = committedUpdate();
    when(dataProductService.getDataProductEntityResponse(any(), eq(DATA_PRODUCT_URN)))
        .thenReturn(null);
    UpdateDataProductResolver resolver =
        new UpdateDataProductResolver(dataProductService, mock(EntityClient.class));
    DataFetchingEnvironment environment = environment();

    ReadAfterWriteTestUtils.assertSavedButUnreadable(
        expectThrows(CompletionException.class, () -> resolver.get(environment).join()));
  }

  @Test
  public void testRejectsBlankNameBeforeWriting() throws Exception {
    DataProductService dataProductService = committedUpdate();
    UpdateDataProductResolver resolver =
        new UpdateDataProductResolver(dataProductService, mock(EntityClient.class));
    DataFetchingEnvironment environment = environment();
    UpdateDataProductInput input = environment.getArgument("input");
    input.setName("   ");

    expectThrows(CompletionException.class, () -> resolver.get(environment).join());
    verify(dataProductService, never()).updateDataProduct(any(), any(), any(), any(), any());
  }

  private static DataProductService committedUpdate() throws Exception {
    DataProductService dataProductService = mock(DataProductService.class);
    when(dataProductService.verifyEntityExists(any(), eq(DATA_PRODUCT_URN))).thenReturn(true);
    when(dataProductService.updateDataProduct(any(), eq(DATA_PRODUCT_URN), any(), any(), any()))
        .thenReturn(DATA_PRODUCT_URN);
    return dataProductService;
  }

  private static DataFetchingEnvironment environment() {
    UpdateDataProductInput input = new UpdateDataProductInput();
    input.setName("Product");
    QueryContext context = getMockAllowContext();
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getArgument(eq("input"))).thenReturn(input);
    when(environment.getArgument(eq("urn"))).thenReturn(DATA_PRODUCT_URN.toString());
    when(environment.getContext()).thenReturn(context);
    return environment;
  }
}
