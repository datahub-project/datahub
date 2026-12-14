package com.linkedin.datahub.upgrade.extension;

import java.lang.annotation.Annotation;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.BeanClassLoaderAware;
import org.springframework.boot.context.annotation.ImportCandidates;
import org.springframework.context.annotation.DeferredImportSelector;
import org.springframework.context.annotation.Import;
import org.springframework.core.annotation.MergedAnnotation;
import org.springframework.core.type.AnnotationMetadata;

/**
 * Imports extension {@code @Configuration} classes into an upgrade context that runs without
 * auto-configuration.
 *
 * <p>The general upgrade context ({@code GeneralUpgradeConfiguration}) enables auto-configuration,
 * so an extension module can contribute beans there through Spring Boot's {@code
 * AutoConfiguration.imports}. The SqlSetup, LoadIndices and Cleanup contexts are built from plain
 * {@code @Configuration} classes and never read that file. LoadIndices and Cleanup still
 * component-scan {@code com.linkedin.gms.factory.*} packages, so an extension that replaces backend
 * beans must be able to load its own beans in those contexts too.
 *
 * <p>This selector is applied through a marker annotation ({@link SqlSetupExtensions}, {@link
 * LoadIndicesExtensions}, {@link CleanupExtensions}) placed on the context's configuration class.
 * For each marker it reads {@code META-INF/spring/<marker fully-qualified name>.imports} from every
 * classpath entry, using the same format as {@code AutoConfiguration.imports}: one class name per
 * line, {@code #} starts a comment. With no such file on the classpath nothing is imported.
 *
 * <p>The listed classes are imported as regular configuration, not as auto-configuration:
 * {@code @AutoConfigureOrder}, {@code @AutoConfigureBefore}/{@code @AutoConfigureAfter}, {@code
 * spring.autoconfigure.exclude} and auto-configuration replacements are not applied. Classes from
 * one file load in the order listed; across jars they follow classpath order.
 *
 * <p>The selector is deferred: extension classes are processed after the context's own
 * configuration, so conditions on them such as {@code @ConditionalOnBean} and
 * {@code @ConditionalOnMissingBean} see the beans the context already defines. The deferral only
 * helps the extension's own conditions; it does not make OSS beans back off. An extension that
 * replaces an OSS bean must mark its bean {@code @Primary}, switch the OSS bean off through the
 * property that selects it, or rely on bean-definition overriding.
 */
@Slf4j
public class UpgradeExtensionImportSelector
    implements DeferredImportSelector, BeanClassLoaderAware {

  @Nullable private ClassLoader beanClassLoader;

  @Override
  public void setBeanClassLoader(@Nonnull ClassLoader classLoader) {
    this.beanClassLoader = classLoader;
  }

  @Override
  @Nonnull
  public String[] selectImports(@Nonnull AnnotationMetadata importingClassMetadata) {
    Set<String> imports = new LinkedHashSet<>();
    for (Class<? extends Annotation> marker : extensionMarkers(importingClassMetadata)) {
      List<String> candidates = ImportCandidates.load(marker, beanClassLoader).getCandidates();
      if (!candidates.isEmpty()) {
        log.info(
            "Loading {} extension configuration(s) for {} into {}: {}",
            candidates.size(),
            marker.getSimpleName(),
            importingClassMetadata.getClassName(),
            candidates);
      }
      imports.addAll(candidates);
    }
    return imports.toArray(String[]::new);
  }

  /** The annotations on the importing class that apply this selector through a meta-annotation. */
  private static List<Class<? extends Annotation>> extensionMarkers(
      AnnotationMetadata importingClassMetadata) {
    Set<Class<? extends Annotation>> markers = new LinkedHashSet<>();
    importingClassMetadata.getAnnotations().stream(Import.class)
        .filter(UpgradeExtensionImportSelector::importsThisSelector)
        .map(MergedAnnotation::getMetaSource)
        .filter(Objects::nonNull)
        .forEach(marker -> markers.add(marker.getType()));
    return List.copyOf(markers);
  }

  private static boolean importsThisSelector(MergedAnnotation<Import> importAnnotation) {
    return Arrays.asList(importAnnotation.getStringArray("value"))
        .contains(UpgradeExtensionImportSelector.class.getName());
  }
}
