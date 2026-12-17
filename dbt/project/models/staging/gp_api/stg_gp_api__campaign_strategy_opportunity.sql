select
    id, created_at::timestamp_ntz as created_at, campaign_strategy_id, `order`, content
from {{ source("gp_api", "campaign_strategy_opportunity") }}
