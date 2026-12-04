{{ config(materialized="sql") }}

-- Salted hash of an identifier, so a masked reader still joins and can still
-- look a row up. The salt lives in a table rather than here so the body can be
-- read with DESCRIBE FUNCTION without giving the salt away; bump the version in
-- the macro's subquery to rotate, which invalidates every earlier hash at once.
--
-- Lower and trim first so the same address hashes alike across sources.
{{ governance_pseudonym_body() }}
;
