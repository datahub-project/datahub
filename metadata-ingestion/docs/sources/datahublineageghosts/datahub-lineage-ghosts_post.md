### Capabilities

Each run reports:

- `ghosts_found` and `edges_to_ghosts`: how many lineage destinations are ghosts, and how many edges point at them.
- `ghosts_by_platform`: ghosts per platform.
- `suggestions`: for the most-referenced ghosts, the ingested dataset with the same name and its platform instance. For example, `142 edges -> urn:li:dataset:(urn:li:dataPlatform:snowflake,db.s.orders,PROD); ingested as urn:li:dataset:(urn:li:dataPlatform:snowflake,prod_a.db.s.orders,PROD) (instance prod_a)`.
- `ghosts_without_suggestion`: ghosts with no ingested counterpart, such as tables that are never ingested.

Schedule the source like any other ingestion recipe to follow the ghost count over time. The count drops as consumers resolve platform instances correctly.

### Limitations

- Only dataset destinations are checked, from dataset lineage and from data job inputs and outputs.
- A suggestion is made only when the names differ by the platform instance. A different case, or a database that is missing from the name, is not matched.
- Each suggestion is one search, so `max_suggestions` bounds the run time on large instances.

### Troubleshooting

If a ghost has a suggestion, fix the consumer that wrote the edge: map its connection to the suggested platform instance in its ingestion recipe. The ghost disappears from the report after the consumer writes the lineage again.
