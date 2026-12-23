# The longest wait between two attempts of a Redshift query that failed for lack of
# cluster resources. Shared by the config bound and the retry, so they cannot drift.
QUERY_RETRY_MAX_BACKOFF_SECONDS = 300
