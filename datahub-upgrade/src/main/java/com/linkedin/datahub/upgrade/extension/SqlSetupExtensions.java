package com.linkedin.datahub.upgrade.extension;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.springframework.context.annotation.Import;

/**
 * Marks the configuration of the {@code -u SqlSetup} context and imports the extension
 * configuration listed in {@code
 * META-INF/spring/com.linkedin.datahub.upgrade.extension.SqlSetupExtensions.imports}.
 *
 * <p>An extension adds SqlSetup steps by defining a {@link
 * com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepContributor} bean in a configuration class
 * listed there. See {@link UpgradeExtensionImportSelector}.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Import(UpgradeExtensionImportSelector.class)
public @interface SqlSetupExtensions {}
