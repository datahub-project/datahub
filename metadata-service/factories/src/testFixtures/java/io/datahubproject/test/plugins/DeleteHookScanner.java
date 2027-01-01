package io.datahubproject.test.plugins;

import com.linkedin.metadata.aspect.plugins.PluginSpec;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.models.registry.ProtectedNames;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Parameter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.mockito.Answers;
import org.mockito.Mockito;
import org.springframework.beans.SimpleTypeConverter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.type.AnnotationMetadata;
import org.springframework.core.type.classreading.MetadataReader;
import org.testng.Assert;

/**
 * Finds the entity types that mutation hooks and side effects supporting {@code DELETE} name. It
 * builds every such {@code @Bean} of the {@code @Configuration} classes in the packages, with
 * mocked arguments and without evaluating conditions, so a bean behind a feature flag is found too.
 * Validators are left out: they can refuse a delete, but have no side effects to skip.
 */
public final class DeleteHookScanner {

  private static final String DELETE = "DELETE";
  private static final String WILDCARD = "*";
  private static final String TEST_CONFIGURATION =
      "org.springframework.boot.test.context.TestConfiguration";
  private static final Pattern PLACEHOLDER_DEFAULT = Pattern.compile("\\$\\{[^:}]+:([^}]*)}");

  /**
   * @param entityTypes each concrete entity type a delete hook names, with the beans that name it
   * @param unbuildable beans the scanner couldn't build, so it can't tell what they name
   */
  public record Result(
      SortedMap<String, SortedSet<String>> entityTypes, List<String> unbuildable) {}

  private DeleteHookScanner() {}

  /**
   * Fails unless the scan built every bean, found each of {@code mustFind}, and every entity type a
   * delete hook names is protected from retirement.
   */
  public static void assertDeleteHookEntityTypesProtected(
      final Result result, final String... mustFind) {
    Assert.assertTrue(
        result.unbuildable().isEmpty(),
        "The scan can't tell which entity types these beans name. Make them buildable from"
            + " mocked arguments: "
            + result.unbuildable());
    // The scan must see the known delete side effects, or the check below passes vacuously.
    for (final String entityType : mustFind) {
      Assert.assertTrue(result.entityTypes().containsKey(entityType), result.toString());
    }
    final Map<String, SortedSet<String>> unprotected = new TreeMap<>(result.entityTypes());
    unprotected.keySet().removeIf(ProtectedNames::isProtectedEntityType);
    Assert.assertTrue(
        unprotected.isEmpty(),
        "Add these entity types to ProtectedNames.DELETE_HOOK_ENTITY_TYPES; the beans that name"
            + " them run on delete: "
            + unprotected);
  }

  public static Result scan(final String... basePackages) {
    final SortedMap<String, SortedSet<String>> entityTypes = new TreeMap<>();
    final List<String> unbuildable = new ArrayList<>();
    for (final Class<?> configClass : configurationClasses(basePackages)) {
      for (final Method method : hookBeanMethods(configClass)) {
        final String beanName = configClass.getSimpleName() + "#" + method.getName();
        final AspectPluginConfig config;
        try {
          config = build(configClass, method).getConfig();
        } catch (InvocationTargetException e) {
          unbuildable.add(beanName + ": " + e.getCause());
          continue;
        } catch (ReflectiveOperationException | RuntimeException e) {
          unbuildable.add(beanName + ": " + e);
          continue;
        }
        if (config == null || !supportsDelete(config)) {
          continue;
        }
        for (final AspectPluginConfig.EntityAspectName name :
            config.getSupportedEntityAspectNames()) {
          // A hook for every entity type can't make every type protected, or none could be
          // retired; only the types a hook names are collected.
          if (!WILDCARD.equals(name.getEntityName())) {
            entityTypes.computeIfAbsent(name.getEntityName(), k -> new TreeSet<>()).add(beanName);
          }
        }
      }
    }
    return new Result(entityTypes, unbuildable);
  }

  private static List<Class<?>> configurationClasses(final String... basePackages) {
    final ClassPathScanningCandidateComponentProvider scanner =
        new ClassPathScanningCandidateComponentProvider(false) {
          // Unlike the default, doesn't evaluate @Conditional: a configuration behind a feature
          // flag is scanned too.
          @Override
          protected boolean isCandidateComponent(final MetadataReader reader) {
            final AnnotationMetadata metadata = reader.getAnnotationMetadata();
            return metadata.isAnnotated(Configuration.class.getName())
                && !metadata.hasAnnotation(TEST_CONFIGURATION);
          }
        };
    final SortedMap<String, Class<?>> classes = new TreeMap<>();
    for (final String basePackage : basePackages) {
      for (final BeanDefinition definition : scanner.findCandidateComponents(basePackage)) {
        try {
          classes.put(definition.getBeanClassName(), Class.forName(definition.getBeanClassName()));
        } catch (ClassNotFoundException | LinkageError e) {
          throw new IllegalStateException("Can't load " + definition.getBeanClassName(), e);
        }
      }
    }
    return List.copyOf(classes.values());
  }

  private static List<Method> hookBeanMethods(final Class<?> configClass) {
    return Arrays.stream(configClass.getDeclaredMethods())
        .filter(method -> method.isAnnotationPresent(Bean.class))
        .filter(method -> PluginSpec.class.isAssignableFrom(method.getReturnType()))
        .filter(method -> !AspectPayloadValidator.class.isAssignableFrom(method.getReturnType()))
        .sorted(Comparator.comparing(Method::getName))
        .toList();
  }

  private static PluginSpec build(final Class<?> configClass, final Method method)
      throws ReflectiveOperationException {
    Object instance = null;
    if (!Modifier.isStatic(method.getModifiers())) {
      final Constructor<?> constructor =
          Arrays.stream(configClass.getDeclaredConstructors())
              .min(Comparator.comparingInt(Constructor::getParameterCount))
              .orElseThrow();
      constructor.setAccessible(true);
      instance = constructor.newInstance(arguments(constructor.getParameters()));
    }
    method.setAccessible(true);
    return (PluginSpec) method.invoke(instance, arguments(method.getParameters()));
  }

  private static Object[] arguments(final Parameter[] parameters) {
    return Arrays.stream(parameters).map(DeleteHookScanner::argument).toArray();
  }

  private static Object argument(final Parameter parameter) {
    final Class<?> type = parameter.getType();
    final Value value = parameter.getAnnotation(Value.class);
    if (value != null && (type == String.class || type.isPrimitive())) {
      // The default of a "${property:default}" placeholder, as when the property isn't set. A
      // primitive needs it too: a bean that validates its settings rejects the type's zero.
      final Matcher placeholder = PLACEHOLDER_DEFAULT.matcher(value.value());
      if (placeholder.matches() && (type == String.class || !placeholder.group(1).isBlank())) {
        return type == String.class
            ? placeholder.group(1)
            : new SimpleTypeConverter().convertIfNecessary(placeholder.group(1).trim(), type);
      }
    }
    if (type.isPrimitive()) {
      // The type's default value: false, 0, 0L, ...
      return Array.get(Array.newInstance(type, 1), 0);
    }
    if (type == String.class) {
      return "";
    }
    if (type == Optional.class) {
      return Optional.empty();
    }
    if (Set.class.isAssignableFrom(type)) {
      return Set.of();
    }
    if (Collection.class.isAssignableFrom(type)) {
      return List.of();
    }
    if (Map.class.isAssignableFrom(type)) {
      return Map.of();
    }
    if (type == ObjectProvider.class) {
      // Answers null, as a provider whose bean is missing does.
      return Mockito.mock(ObjectProvider.class);
    }
    return Mockito.mock(type, Answers.RETURNS_MOCKS);
  }

  private static boolean supportsDelete(final AspectPluginConfig config) {
    return config.getSupportedOperations().stream()
        .anyMatch(op -> WILDCARD.equals(op) || DELETE.equalsIgnoreCase(op));
  }
}
