# Development notes

## Changes made in this refactor

1. Replaced loose `src/` scripts with the installable `insurance_etl` package.
2. Replaced local JSON watermarking with append-only external UC Delta history.
3. Replaced SQL text substitution with native named parameter binding and `IDENTIFIER`.
4. Replaced the Spark Cosmos connector with the async Azure Cosmos Python SDK.
5. Kept document processing distributed through serverless-supported `mapInPandas`.
6. Added UC upload metrics and safe watermark commit ordering.
7. Added thin notebooks and serverless Asset Bundle jobs for all environments.
8. Added unit tests and straightforward deployment guidance.

## Deliberate boundaries

- Data validation is not implemented in Python; it belongs in the final SELECT.
- The existing SELECT logic is retained even where its final business rules remain open.
- Lane 2 business-specific extraction and comparison are deferred.
- Catalogs, schemas, external locations, secrets, and Cosmos infrastructure remain platform
  prerequisites rather than application-created resources.
