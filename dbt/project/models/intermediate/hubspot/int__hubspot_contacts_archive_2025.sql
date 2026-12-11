-- Archived HubSpot contacts prioritizing 2025 election dates
-- Selects from the archive to get historical data with 2025 election dates
with
    -- Pick the version first, then suppress, so a registered value on one version
    -- removes the contact rather than promoting an older version of it.
    current_version as (
        select *
        -- Every version, not only the open ones: the ranking below picks 2025
        -- election dates across them. Suppression runs after the pick, as before.
        from {{ source("archives", "snapshot__hubspot_api_contacts_20261210") }}
        qualify
            row_number() over (
                partition by id
                order by
                    case
                        when year(properties_general_election_date) = 2025
                        then properties_general_election_date
                    end desc nulls last,
                    case
                        when year(properties_election_date) = 2025
                        then properties_election_date
                    end desc nulls last,
                    case
                        when year(properties_primary_election_date) = 2025
                        then properties_primary_election_date
                    end desc nulls last,
                    dbt_valid_from desc
            )
            = 1
    )

select
    -- fmt: off
    * except (dbt_scd_id, dbt_updated_at, dbt_valid_from, dbt_valid_to, createdAt, updatedAt),
    createdAt as created_at,
    updatedAt as updated_at
    -- fmt: on
from current_version
where
    {{
        dsar_first_party_not_suppressed(
            "id", "hs_contact_id", "properties_email", "properties_phone"
        )
    }}
