select
    id,
    choice_id,
    `position`,
    `key`,
    kind,
    title,
    resident_interest,
    resident_interest_source,
    first_win,
    first_win_source,
    picked
from {{ source("gp_api", "priority_focus_option") }}
