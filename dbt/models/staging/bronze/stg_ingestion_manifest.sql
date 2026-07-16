select
    mode::varchar as mode,
    dataset_handle::varchar as dataset_handle,
    source_file::varchar as source_file,
    source_sha256::varchar as source_sha256,
    source_rows::bigint as source_rows,
    bronze_rows::bigint as bronze_rows,
    min_step::integer as min_step,
    max_step::integer as max_step,
    partition_count::integer as partition_count,
    ingested_at::timestamptz as ingested_at
from {{ source('bronze', 'ingestion_manifest') }}
