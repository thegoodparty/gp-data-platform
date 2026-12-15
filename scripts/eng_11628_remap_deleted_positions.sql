-- ENG-11628: move gp-api organizations off 12 BallotReady positions that
-- BallotReady has deleted.
--
-- Run against gp-api prod (psql service=gpapi-prod) by someone with write access.
--
-- Why a manual migration: BallotReady no longer returns these 12 positions,
-- even when asked by ID, so the backfill seed cannot restore them. Each one has
-- a current BallotReady position that replaced it. This script links the
-- affected organizations to that replacement.
--
-- Scope: only these 12 positions (22 organizations on 2026-12-08). The other
-- missing positions are restored by the seed ballotready_api_position_backfill
-- in gp-data-platform, so they must not be remapped here.
--
-- How each replacement was chosen:
-- - Same office and state in the current BallotReady data.
-- - Where BallotReady has two copies of a school board, the one with the
-- same number of seats as the old position's last race.
-- - Chehalis: the old positions 340329 and 340330 existed alongside
-- District 1 to 4 and held their races in odd years (2021, 2025). They were
-- the at-large seats, now "At Large, Position 1" and "At Large, Position 2".
-- - Russell County USD 407 Positions 4 and 6 both map to the 4-seat board
-- position. BallotReady no longer has one position per seat.
--
-- Existing override_district_id and custom_position_name values are kept.
-- The script stops without changes if the number of organizations is not 22.
-- Run it with: psql service=gpapi-prod -v ON_ERROR_STOP=1 -f <this file>
begin
;

CREATE TEMP TABLE deleted_position_map (
    br_database_id  int  NOT NULL,
    old_position_id text PRIMARY KEY,
    new_position_id text NOT NULL,
    old_name        text NOT NULL,
    new_name        text NOT NULL
) ON COMMIT DROP;

INSERT INTO deleted_position_map VALUES
    (340329, '8541b08f-3f38-c7c2-c5ba-4bb423fc2b40', 'b0a8fae9-e4aa-58ba-18c2-dde19aa16fe5', 'Chehalis City Council - Position 1 (WA)', 'Chehalis City Council - At Large, Position 1'),
    (340330, '8aa9c6b2-3fbc-f061-a4b3-4166e3401592', 'ef1e6450-25b8-0049-bd79-d04e1864aa9c', 'Chehalis City Council - Position 2 (WA)', 'Chehalis City Council - At Large, Position 2'),
    (391147, 'bc50a4ec-69f9-ad55-61f6-c4907624b0ec', '442917c2-941f-6168-f37d-2d6c6f1ab5bb', 'BOLD School Board (MN)', 'Bird Island-Olivia-Lake Lillian School Board (4 seats)'),
    (415027, 'abc3a246-84e4-2ae4-f350-bf68b01a40c7', 'bb49df2f-9aba-cf48-86a6-16c05762cd32', 'Philadelphia City Commission (PA)', 'Philadelphia City Commission'),
    (109732, 'c4bdd04f-b8cd-f9f3-108e-48d42caaa07e', 'ab70a958-3418-a31c-3b0f-fdc73178721c', 'Butterfield School Board (MN)', 'Butterfield-Odin School Board (4 seats)'),
    (110634, '67531229-dfa7-3ab8-2f82-78d9c3b69b00', '17ae1d79-4695-5dec-ef61-bfe9f7e4adef', 'North St. Paul-Maplewood School Board (MN)', 'North St. Paul-Maplewood School Board (4 seats)'),
    (78436,  'b9610f03-a96b-e32f-ba1a-a34bc0ff3cf6', '72deb32c-48da-0db4-6bb8-1d49d5e6d0d9', 'Russell County USD 407 School Board - Position 4 (KS)', 'Russell County USD 407 School Board (4 seats)'),
    (78438,  '641a571d-86e2-0b69-b7c4-05918e908628', '72deb32c-48da-0db4-6bb8-1d49d5e6d0d9', 'Russell County USD 407 School Board - Position 6 (KS)', 'Russell County USD 407 School Board (4 seats)'),
    (128974, '99676de6-a600-1f45-c687-e231043673c9', 'd6549d80-fcf2-8b67-f1f1-7842b4897d80', 'Houston County Revenue Commissioner (AL)', 'Houston County Revenue Commissioner'),
    (128797, 'b7cc7af4-6c39-b844-0fa2-fce1ae632805', '00d92675-9970-737d-17e0-fcd08e4168f3', 'Mobile County Revenue Commissioner (AL)', 'Mobile County Revenue Commissioner'),
    (205357, '024a6900-fd10-623d-bf95-c7403d3b1d90', '28e60cd9-bbdc-cf98-e72a-df9e6c3503ec', 'Vienna Town Council (VA)', 'Vienna Town Council'),
    (188892, 'd1e0fac1-2fb2-b8a5-b9d2-5c81e3ed38e7', '2ae90c51-f22e-2a8a-1831-ccfb37625775', 'Marion County Clerk (IN)', 'Marion County Circuit Court Clerk');

-- Preview: the organizations that will change.
select o.slug, m.br_database_id, m.old_name, m.new_name
from organization o
join deleted_position_map m on o.position_id = m.old_position_id
order by m.br_database_id, o.slug
;

-- Stops the transaction (division by zero) unless exactly 22 organizations match.
select 1 / (case when count(*) = 22 then 1 else 0 end) as count_is_22
from organization o
join deleted_position_map m on o.position_id = m.old_position_id
;

UPDATE organization o
SET position_id = m.new_position_id,
    updated_at  = now()
FROM deleted_position_map m
WHERE o.position_id = m.old_position_id;

commit
;
