package com.linkedin.metadata.search.quality;

import java.util.List;
import org.testng.IMethodInstance;
import org.testng.IMethodInterceptor;
import org.testng.ITestContext;

/**
 * Keeps the core tests out of a profile's classes. A profile class extends {@link
 * SearchQualityV3TestBase} to load the pack and search it, and so inherits the core tests, which
 * the core engine classes already run. This drops, for a profile class only, every test that {@link
 * SearchQualityV3TestBase} declares, so a core test added later is left out as well.
 */
public final class ProfileTestsOnly implements IMethodInterceptor {
  @Override
  public List<IMethodInstance> intercept(List<IMethodInstance> methods, ITestContext context) {
    return methods.stream()
        .filter(
            method ->
                !(method.getInstance() instanceof SearchQualityBusinessNameOrientedTiersV3TestBase)
                    || method.getMethod().getConstructorOrMethod().getDeclaringClass()
                        != SearchQualityV3TestBase.class)
        .toList();
  }
}
