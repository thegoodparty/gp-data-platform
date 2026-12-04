-- Every Position id a gp-api organization holds must be published, or the
-- nightly swap deletes the row and gp-api's daily dispatches skip that office.
-- Warn, not error: the fix is a repoint in gp-api's database, which no model
-- here can make, and failing would only stop the mart from shipping.
{{ config(severity="warn") }}

select organization.slug, organization.position_id
from {{ ref("stg_airbyte_source__gp_api_db_organization") }} as organization
left anti join
    {{ ref("m_election_api__position") }} as position
    on position.id = organization.position_id
where organization.position_id is not null
