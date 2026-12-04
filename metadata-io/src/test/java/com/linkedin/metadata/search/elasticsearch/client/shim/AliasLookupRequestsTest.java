package com.linkedin.metadata.search.elasticsearch.client.shim;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.action.support.IndicesOptions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AliasLookupRequestsTest {

  @Test
  public void singleConcreteAliasBecomesIndexFirst() {
    GetAliasesRequest request = new GetAliasesRequest("my_index_v3");

    GetAliasesRequest scoped = AliasLookupRequests.indexScoped(request);

    assertEquals(scoped.indices(), new String[] {"my_index_v3"});
    assertEquals(scoped.aliases(), new String[] {"my_index_v3"});
  }

  @Test
  public void rewriteKeepsIndicesOptionsAndLocal() {
    IndicesOptions options = IndicesOptions.lenientExpandOpen();
    GetAliasesRequest request = new GetAliasesRequest("my_index_v3");
    request.indicesOptions(options);
    request.local(true);

    GetAliasesRequest scoped = AliasLookupRequests.indexScoped(request);

    assertEquals(scoped.indicesOptions(), options);
    assertEquals(scoped.local(), true);
  }

  @Test
  public void rewriteDoesNotModifyTheCallersRequest() {
    GetAliasesRequest request = new GetAliasesRequest("my_index_v3");

    AliasLookupRequests.indexScoped(request);

    assertEquals(request.indices(), new String[0]);
    assertEquals(request.aliases(), new String[] {"my_index_v3"});
  }

  @DataProvider(name = "requestsLeftAlone")
  public Object[][] requestsLeftAlone() {
    return new Object[][] {
      {"no alias and no index", new GetAliasesRequest()},
      {"no alias, index only", new GetAliasesRequest().indices("my_index_v3")},
      {"alias with an index already set", new GetAliasesRequest("my_alias").indices("my_index*")},
      {"two aliases", new GetAliasesRequest("alias_a", "alias_b")},
      {"wildcard alias", new GetAliasesRequest("my_index*")},
      {"match-all alias", new GetAliasesRequest("*")},
      {"_all alias", new GetAliasesRequest("_all")},
      {"_ALL alias", new GetAliasesRequest("_ALL")},
      {"comma list in one name", new GetAliasesRequest("alias_a,alias_b")},
      {"excluded alias", new GetAliasesRequest("-my_alias")},
      {"empty alias name", new GetAliasesRequest("")}
    };
  }

  @Test(dataProvider = "requestsLeftAlone")
  public void otherRequestsAreReturnedUnchanged(String description, GetAliasesRequest request) {
    assertSame(AliasLookupRequests.indexScoped(request), request, description);
  }
}
