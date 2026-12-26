### Capabilities

#### How Calls Are Found

String literals are compared with the paths in the specifications, so no language-specific parser or build is needed. For example, these all match `GET /api/v1/orders/{orderId}`:

```text
@GET("/api/$V1/orders/{id}")                              Kotlin
"/api/v1/orders/\(order.id)"                              Swift
client.get(`${BASE_URL}/v1/orders/${order.id}?lang=en`)   TypeScript
```

- String constants are filled in when their name has a single value in the code base.
- The first path segment can be missing from the literal, because it is often part of a base URL.
- Comments are ignored. Tests and build output are excluded by the default `file_pattern`.
- If a path has several HTTP methods, the method is read from the code next to the literal. If it is not there, the call is counted in `calls_with_unknown_method` and no lineage is emitted for it.

Each lineage edge has a `location` property with the file and line of the first match.

### Limitations

- A match means that the path is in the code, not that the call is reachable or used.
- Paths that are put together from several strings, or by a generated client, are not found.
- If an application also uses the same path as a route of its own, it is reported as a call. Restrict `file_pattern` to the networking code in that case.
- A run replaces the `applicationLineage` of the application, including edges from other sources. List all APIs of an application in one recipe.
- If a specification or the code cannot be read, or nothing is found, no lineage is written and existing lineage is kept.

### Troubleshooting

#### No API Calls Found

Check that `file_extensions` and `file_pattern` include the networking code (`files_scanned` in the report), and that the literals have the same path as the specification.
