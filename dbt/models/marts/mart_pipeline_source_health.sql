{{ config(contract={"enforced": true}) }}

select
    mode::varchar as mode,
    dataset_handle::varchar as dataset_handle,
    source_sha256::varchar as source_sha256,
    source_rows::bigint as source_rows,
    bronze_rows::bigint as bronze_rows,
    partition_count::integer as partition_count,
    ingested_at::timestamp as ingested_at,
    date_diff('hour', ingested_at, current_timestamp)::integer as source_age_hours,
    case
        when source_rows != bronze_rows then 'error'
        when date_diff('hour', ingested_at, current_timestamp) >= 168 then 'error'
        when date_diff('hour', ingested_at, current_timestamp) >= 48 then 'warning'
        else 'healthy'
    end::varchar as source_status
from {{ ref('stg_ingestion_manifest') }}
