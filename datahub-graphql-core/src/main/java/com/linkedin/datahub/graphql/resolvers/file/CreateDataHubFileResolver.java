package com.linkedin.datahub.graphql.resolvers.file;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.CreateDataHubFileInput;
import com.linkedin.datahub.graphql.generated.CreateDataHubFileResponse;
import com.linkedin.datahub.graphql.generated.DataHubFile;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.types.file.DataHubFileMapper;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.config.ObjectStorageConfiguration;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.DataHubFileService;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageClient;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public class CreateDataHubFileResolver
    implements DataFetcher<CompletableFuture<CreateDataHubFileResponse>> {

  private static final Set<String> REQUIRED_ASPECTS =
      Set.of(com.linkedin.metadata.Constants.DATAHUB_FILE_INFO_ASPECT_NAME);

  private final DataHubFileService _dataHubFileService;
  @Nullable private final ObjectStorageClient _objectStorageClient;
  private final ObjectStorageConfiguration _objectStorageConfiguration;

  @Override
  public CompletableFuture<CreateDataHubFileResponse> get(DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final CreateDataHubFileInput input =
        bindArgument(environment.getArgument("input"), CreateDataHubFileInput.class);

    if (_objectStorageClient == null || !_objectStorageClient.isConfigured()) {
      throw new IllegalArgumentException("Object storage is not configured");
    }
    String storageBucket = _objectStorageClient.storageBucket();
    if (storageBucket == null || storageBucket.isEmpty()) {
      throw new IllegalArgumentException("Object storage bucket is not configured");
    }

    String id = input.getId();
    // Rebuild the key GetPresignedUploadUrlResolver uploaded to rather than trusting the client's
    // storageKey: it ignores a custom asset path prefix, and entity deletion deletes this key.
    String storageKey =
        String.format(
            "%s/%s%s%s",
            _objectStorageConfiguration.getAssetPathPrefix(),
            id,
            Constants.S3_FILE_ID_NAME_SEPARATOR,
            input.getOriginalFileName());

    com.linkedin.file.BucketStorageLocation bucketStorageLocation =
        new com.linkedin.file.BucketStorageLocation();
    bucketStorageLocation.setStorageBucket(storageBucket);
    bucketStorageLocation.setStorageKey(storageKey);

    String originalFileName = input.getOriginalFileName();
    String mimeType = input.getMimeType();
    Long sizeInBytes = input.getSizeInBytes();
    com.linkedin.file.FileUploadScenario scenario =
        com.linkedin.file.FileUploadScenario.valueOf(input.getScenario().toString());
    String contentHash = input.getContentHash();

    Urn referencedByAsset = null;
    if (input.getReferencedByAsset() != null) {
      referencedByAsset = UrnUtils.getUrn(input.getReferencedByAsset());
    }

    Urn schemaField = null;
    if (input.getSchemaField() != null) {
      schemaField = UrnUtils.getUrn(input.getSchemaField());
    }

    final Urn finalReferencedByAsset = referencedByAsset;
    final Urn finalSchemaField = schemaField;
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            final Urn fileUrn =
                _dataHubFileService.createDataHubFile(
                    context.getOperationContext(),
                    id,
                    bucketStorageLocation,
                    originalFileName,
                    mimeType,
                    sizeInBytes,
                    scenario,
                    finalReferencedByAsset,
                    finalSchemaField,
                    contentHash);

            DataHubFile file =
                DataHubFileMapper.map(
                    context,
                    ReadAfterWriteUtils.resolveAfterWrite(
                        context,
                        WrittenEntity.withoutAspects(fileUrn),
                        REQUIRED_ASPECTS,
                        REQUIRED_ASPECTS,
                        _dataHubFileService::getDataHubFileEntityResponse));

            CreateDataHubFileResponse result = new CreateDataHubFileResponse();
            result.setFile(file);
            return result;
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to create DataHub file with id %s", id), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}
