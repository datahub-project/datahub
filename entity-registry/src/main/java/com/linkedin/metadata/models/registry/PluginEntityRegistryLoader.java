package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.aspect.plugins.PluginFactory;
import com.linkedin.metadata.aspect.plugins.config.PluginConfiguration;
import com.linkedin.metadata.models.registry.config.EntityRegistryLoadResult;
import com.linkedin.metadata.models.registry.config.LoadStatus;
import com.linkedin.util.Pair;
import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.maven.artifact.versioning.ComparableVersion;

@Slf4j
public class PluginEntityRegistryLoader {
  private static int _MAXLOADFAILURES = 5;
  private final Boolean scanningEnabled;
  private final String pluginDirectory;
  private final int loadDelaySeconds;
  private final boolean ignoreFailureWhenLoadingRegistry;
  // Registry Name -> Registry Version -> (Registry, LoadResult)
  private final Map<String, Map<ComparableVersion, Pair<EntityRegistry, EntityRegistryLoadResult>>>
      patchRegistries;
  private MergedEntityRegistry mergedEntityRegistry;

  @Nullable
  private final BiFunction<PluginConfiguration, List<ClassLoader>, PluginFactory>
      pluginFactoryProvider;

  @Nonnull private final RetiredNameConflictListener retiredNameConflictListener;

  private boolean started = false;
  private final Lock lock = new ReentrantLock();
  private final Condition initialized = lock.newCondition();
  private boolean booted = false;
  private final ScheduledExecutorService executorService = Executors.newScheduledThreadPool(1);
  private final AtomicReference<Throwable> initFailure = new AtomicReference<>();

  public PluginEntityRegistryLoader(
      String pluginDirectory,
      int loadDelaySeconds,
      boolean ignoreFailureWhenLoadingRegistry,
      @Nullable
          BiFunction<PluginConfiguration, List<ClassLoader>, PluginFactory> pluginFactoryProvider,
      @Nonnull final RetiredNameConflictListener retiredNameConflictListener) {
    File directory = new File(pluginDirectory);
    if (!directory.exists() || !directory.isDirectory()) {
      log.warn(
          "{} directory does not exist or is not a directory. Plugin scanning will be disabled.",
          directory);
      scanningEnabled = false;
    } else {
      scanningEnabled = true;
    }
    this.pluginDirectory = pluginDirectory;
    this.patchRegistries = new HashMap<>();
    this.loadDelaySeconds = loadDelaySeconds;
    this.ignoreFailureWhenLoadingRegistry = ignoreFailureWhenLoadingRegistry;
    this.pluginFactoryProvider = pluginFactoryProvider;
    this.retiredNameConflictListener = retiredNameConflictListener;
  }

  public Map<String, Map<ComparableVersion, Pair<EntityRegistry, EntityRegistryLoadResult>>>
      getPatchRegistries() {
    return patchRegistries;
  }

  public PluginEntityRegistryLoader withBaseRegistry(MergedEntityRegistry baseEntityRegistry) {
    this.mergedEntityRegistry = baseEntityRegistry;
    return this;
  }

  public PluginEntityRegistryLoader start(boolean waitForInitialization)
      throws InterruptedException {
    if (started) {
      log.warn("Already started!. Skipping");
      return this;
    }
    if (!scanningEnabled) {
      return this;
    }

    executorService.scheduleAtFixedRate(
        () -> {
          lock.lock();
          try {
            Path rootPath = Paths.get(this.pluginDirectory);
            int rootDepth = rootPath.getNameCount();
            List<Path> paths;
            try (Stream<Path> walk = Files.walk(rootPath, 2)) {
              paths =
                  walk.filter(x -> x.getNameCount() - rootDepth == 2).collect(Collectors.toList());
            }
            log.debug("Size of list {}", paths.size());
            if (log.isDebugEnabled()) {
              log.debug(
                  "Paths : {}",
                  paths.stream().map(x -> x.toString() + ";").collect(Collectors.joining()));
            }
            List<Path> versionedPaths =
                paths.stream()
                    .filter(
                        path -> {
                          try {
                            ComparableVersion comparableVersion =
                                new ComparableVersion(path.getName(rootDepth + 1).toString());
                            return true;
                          } catch (Exception e) {
                            log.warn(
                                String.format(
                                    "Will skip %s since we weren't able to parse a legal version from it",
                                    path.toString()));
                            return false;
                          }
                        })
                    .sorted(
                        (path1, path2) -> {
                          if (path1.getName(rootDepth).equals(path2.getName(rootDepth))) {
                            return new ComparableVersion(path1.getName(rootDepth + 1).toString())
                                .compareTo(
                                    new ComparableVersion(path2.getName(rootDepth + 1).toString()));
                          } else {
                            return path1.getName(rootDepth).compareTo(path2.getName(rootDepth));
                          }
                        })
                    .collect(Collectors.toList());
            if (log.isDebugEnabled()) {
              log.debug(
                  "Will be loading paths in this order {}",
                  versionedPaths.stream().map(p -> p.toString()).collect(Collectors.joining(";")));
            }

            for (Path x : versionedPaths) {
              try {
                loadOneRegistry(
                    this.mergedEntityRegistry,
                    x.getName(rootDepth).toString(),
                    x.getName(rootDepth + 1).toString(),
                    x.toString());
              } catch (FatalEntityRegistryException e) {
                // Always fail hard: conflicting edge ownership, or a plugin that conflicts with
                // the tombstones, must not be soft-ignored.
                initFailure.compareAndSet(null, e);
              } catch (Exception | EntityRegistryException e) {
                if (!ignoreFailureWhenLoadingRegistry) {
                  initFailure.compareAndSet(null, e);
                }
              }
            }
          } catch (Exception e) {
            log.warn("Failed to walk directory with exception", e);
          } finally {
            booted = true;
            initialized.signal();
            lock.unlock();
          }
        },
        0,
        loadDelaySeconds,
        TimeUnit.SECONDS);
    started = true;
    if (waitForInitialization) {
      lock.lock();
      try {
        while (!booted) {
          initialized.await(100, TimeUnit.SECONDS);
        }
      } finally {
        lock.unlock();
      }

      // propagate failure to the caller — fatal registry failures always fail hard
      Throwable failure = initFailure.get();
      if (failure != null
          && (failure instanceof FatalEntityRegistryException
              || !ignoreFailureWhenLoadingRegistry)) {
        // The scan thread isn't a daemon: left running, it would keep the JVM alive after the
        // failed start.
        executorService.shutdownNow();
        throw new RuntimeException("Failed to initialize plugin registry.", failure);
      }
    }
    return this;
  }

  private void loadOneRegistry(
      MergedEntityRegistry parentRegistry,
      String registryName,
      String registryVersionStr,
      String patchDirectory)
      throws EntityRegistryException, IOException {
    ComparableVersion registryVersion = new ComparableVersion("0.0.0-dev");
    try {
      ComparableVersion maybeVersion = new ComparableVersion(registryVersionStr);
      log.debug("{}: Found registry version {}", this, maybeVersion);
      registryVersion = maybeVersion;
    } catch (IllegalArgumentException ie) {
      log.warn(
          "Found un-parseable registry version {}, will default to {}",
          registryVersionStr,
          registryVersion);
    }

    if (registryExists(registryName, registryVersion)) {
      log.debug(
          "Registry {}:{} already exists. Skipping loading...", registryName, registryVersion);
      return;
    } else {
      log.info("{}: Registry {}:{} discovered. Loading...", this, registryName, registryVersion);
    }

    EntityRegistryLoadResult.EntityRegistryLoadResultBuilder loadResultBuilder =
        EntityRegistryLoadResult.builder().registryLocation(patchDirectory);
    EntityRegistry entityRegistry = null;
    try {
      // Before the plugin's schemas load: a plugin that lists a retired aspect would otherwise
      // fail on the aspect's missing schema, which ignoreFailureWhenLoadingRegistry swallows.
      final Pair<Path, Path> fileAndClassPath =
          PatchEntityRegistry.getFileAndClassPath(patchDirectory);
      parentRegistry.checkRetiredNames(
          RegistryNames.ofPluginFile(
              registryName,
              registryVersion,
              PatchEntityRegistry.readEntities(fileAndClassPath.getFirst())));
      entityRegistry =
          new PatchEntityRegistry(
              fileAndClassPath, registryName, registryVersion, pluginFactoryProvider);
      parentRegistry.apply(entityRegistry);
      loadResultBuilder.loadResult(LoadStatus.SUCCESS);

      // Load plugin information
      loadResultBuilder.plugins(entityRegistry.getPluginFactory().getPluginLoadResult());

      log.info("Loaded registry {} successfully", entityRegistry);
    } catch (RetiredNameConflictException e) {
      // The checks run before the registry changes, so refusing the version leaves it as it was.
      // Recording the failure lets the retry limit stop rescans from refusing it forever.
      log.error(
          "{}: Refused registry {}:{}. {}", this, registryName, registryVersion, e.getMessage());
      markFailed(loadResultBuilder, e);
      addLoadResult(registryName, registryVersion, loadResultBuilder.build(), entityRegistry);
      try {
        retiredNameConflictListener.onConflict(registryName, registryVersion, e);
      } catch (RuntimeException listenerFailure) {
        // A listener exception escaping here would replace the conflict, and the scan loop
        // soft-ignores anything that isn't fatal.
        log.warn(
            "{}: Retired-name conflict listener failed for registry {}:{}",
            this,
            registryName,
            registryVersion,
            listenerFailure);
        e.addSuppressed(listenerFailure);
      }
      // Always rethrow — soft-ignore must not swallow a tombstone conflict
      throw e;
    } catch (RelationshipEdgeUniquenessException e) {
      log.error(
          "{}: Failed to load registry {} due to a relationship edge uniqueness conflict: {}",
          this,
          registryName,
          e.getMessage(),
          e);
      markFailed(loadResultBuilder, e);
      // Record before rethrowing so a hot-loaded plugin counts toward the retry cap and shows as
      // failed. Always rethrow — soft-ignore must not swallow edge ownership conflicts.
      addLoadResult(registryName, registryVersion, loadResultBuilder.build(), entityRegistry);
      throw e;
    } catch (Exception | EntityRegistryException e) {
      log.error("{}: Failed to load registry {} with {}", this, registryName, e.getMessage(), e);
      markFailed(loadResultBuilder, e);
      if (!ignoreFailureWhenLoadingRegistry) {
        addLoadResult(registryName, registryVersion, loadResultBuilder.build(), entityRegistry);
        throw e;
      }
    }

    addLoadResult(registryName, registryVersion, loadResultBuilder.build(), entityRegistry);
  }

  /** Records a failed load, with the stack trace as the reason, counting toward the retry cap. */
  private static void markFailed(
      @Nonnull final EntityRegistryLoadResult.EntityRegistryLoadResultBuilder loadResultBuilder,
      @Nonnull final Throwable e) {
    final StringWriter sw = new StringWriter();
    e.printStackTrace(new PrintWriter(sw));
    loadResultBuilder.loadResult(LoadStatus.FAILURE).failureReason(sw.toString()).failureCount(1);
  }

  private boolean registryExists(String registryName, ComparableVersion registryVersion) {
    Map<ComparableVersion, Pair<EntityRegistry, EntityRegistryLoadResult>> nameTree =
        patchRegistries.getOrDefault(registryName, new HashMap<>());
    if (nameTree.containsKey(registryVersion)
        && ((nameTree.get(registryVersion).getSecond().getLoadResult() == LoadStatus.SUCCESS)
            || (nameTree.get(registryVersion).getSecond().getFailureCount() == _MAXLOADFAILURES))) {
      return true;
    }
    return false;
  }

  private void addLoadResult(
      String registryName,
      ComparableVersion semanticVersion,
      EntityRegistryLoadResult loadResult,
      EntityRegistry e) {
    Map<ComparableVersion, Pair<EntityRegistry, EntityRegistryLoadResult>> nameTree =
        patchRegistries.getOrDefault(registryName, new HashMap<>());
    if (nameTree.containsKey(semanticVersion)) {
      if ((loadResult.getLoadResult() == LoadStatus.FAILURE)
          && (nameTree.get(semanticVersion).getSecond().getLoadResult() == LoadStatus.FAILURE)) {
        // previous load and current loads are both failures
        loadResult.setFailureCount(nameTree.get(semanticVersion).getSecond().getFailureCount() + 1);
        if (loadResult.getFailureCount() == _MAXLOADFAILURES) {
          // Abandoning this registry version forever
          log.error(
              "Tried {} times. Failed to load registry {} with {}",
              loadResult.getFailureCount(),
              registryName,
              loadResult.getFailureReason());
        }
      }
      log.warn(
          String.format(
              "Attempt %d to re-load registry %s: %s",
              loadResult.getFailureCount(), registryName, semanticVersion));
    }
    nameTree.put(semanticVersion, new Pair<>(e, loadResult));
    patchRegistries.put(registryName, nameTree);
  }
}
