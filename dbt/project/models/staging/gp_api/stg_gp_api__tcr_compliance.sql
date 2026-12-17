select
    id,
    ein,
    email,
    phone,
    status,
    created_at::timestamp_ntz as created_at,
    filing_url,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    tdlc_number,
    `postalAddress` as postaladdress,
    committee_name,
    website_domain,
    peerly_identity_id,
    peerly_registration_link,
    peerly_identity_profile_link,
    peerly_10dlc_brand_submission_key
from {{ source("gp_api", "tcr_compliance") }}
