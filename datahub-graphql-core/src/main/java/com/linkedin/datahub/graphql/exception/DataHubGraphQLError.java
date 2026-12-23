package com.linkedin.datahub.graphql.exception;

import static graphql.Assert.*;

import graphql.ErrorType;
import graphql.GraphQLError;
import graphql.GraphqlErrorHelper;
import graphql.PublicApi;
import graphql.execution.ResultPath;
import graphql.language.SourceLocation;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@PublicApi
public class DataHubGraphQLError implements GraphQLError {

  private final String message;
  private final List<Object> path;
  private final DataHubGraphQLErrorCode errorCode;
  private final List<SourceLocation> locations;
  private final Map<String, Object> extensions;

  public DataHubGraphQLError(
      String message,
      ResultPath path,
      SourceLocation sourceLocation,
      DataHubGraphQLErrorCode errorCode) {
    this(message, path, sourceLocation, errorCode, null);
  }

  public DataHubGraphQLError(
      String message,
      ResultPath path,
      SourceLocation sourceLocation,
      DataHubGraphQLErrorCode errorCode,
      String errorSource) {
    this.path = assertNotNull(path).toList();
    this.errorCode = assertNotNull(errorCode);
    this.locations = Collections.singletonList(sourceLocation);
    this.message = message;
    this.extensions = buildExtensions(errorCode, errorSource);
  }

  private Map<String, Object> buildExtensions(
      DataHubGraphQLErrorCode errorCode, String errorSource) {
    final Map<String, Object> extensions = new LinkedHashMap<>();
    extensions.put("code", errorCode.getCode());
    extensions.put("type", errorCode.toString());
    if (errorSource != null) {
      extensions.put("errorSource", errorSource);
    }
    return extensions;
  }

  /** Adds an extension beside {@code code} and {@code type}, for errors that carry their own. */
  public DataHubGraphQLError withExtension(String key, Object value) {
    extensions.put(key, value);
    return this;
  }

  public int getErrorCode() {
    return errorCode.getCode();
  }

  @Override
  public String getMessage() {
    return message;
  }

  @Override
  public List<SourceLocation> getLocations() {
    return locations;
  }

  @Override
  public List<Object> getPath() {
    return path;
  }

  @Override
  public Map<String, Object> getExtensions() {
    return extensions;
  }

  @Override
  public ErrorType getErrorType() {
    return ErrorType.DataFetchingException;
  }

  @Override
  public String toString() {
    return "DataHubGraphQLError{"
        + "path="
        + path
        + ", code="
        + errorCode
        + ", locations="
        + locations
        + '}';
  }

  @SuppressWarnings("EqualsWhichDoesntCheckParameterClass")
  @Override
  public boolean equals(Object o) {
    return GraphqlErrorHelper.equals(this, o);
  }

  @Override
  public int hashCode() {
    return GraphqlErrorHelper.hashCode(this);
  }
}
