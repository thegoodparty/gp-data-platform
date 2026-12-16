select
    id,
    conversation_id,
    agent_run_id,
    `index`,
    role,
    parts,
    model,
    input_tokens,
    output_tokens,
    cache_read_tokens,
    cache_write_tokens,
    created_at::timestamp_ntz as created_at
from {{ source("gp_api", "agent_message") }}
