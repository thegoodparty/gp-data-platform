{{ config(materialized="sql") }}

-- Kept after the closed_until_classified row filter was dropped, so a build
-- cannot remove a function a live policy still names while the Terraform
-- change that deletes those policies is still waiting on approval. Remove in a
-- follow-up once no policy references it.
create or replace function {{ this }} ()
returns boolean deterministic
return false
;
