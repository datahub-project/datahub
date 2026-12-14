package com.linkedin.datahub.upgrade.extension;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.context.annotation.Import;

/**
 * Test-only marker. Its {@code .imports} file lives in test resources, so no upgrade context reads
 * it and other tests in the module are unaffected.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Import(UpgradeExtensionImportSelector.class)
@interface TestUpgradeExtensions {}
