# Segmentation dimensions reference

Part of the **win-analytics-knowledge** skill. Slicing the Win population.

## Quick reference

- **Business context:** the dimensions you cut Win analyses by — office level, type, state, party, Pro, ICP, viability, CaS support.
- **Entity grain:** `users_win_candidacy` (one row per `campaign_version_id`); most dimensions are available there with no join.
- **Standard hygiene filter:** `is_latest_version AND NOT is_demo`. ICP is a **slicing dimension, not a filter** (DATA-1935).

## Routing triggers

- IF the dimension is in the table below → it's on `users_win_candidacy` directly (no join).
- IF you need `is_open_seat` / `is_partisan` → join `mart_civics.candidacy` (see [joins.md](joins.md)). `is_incumbent` is on `users_win_candidacy` directly since DATA-2491.
- IF you're tempted to **filter** on `icp_office_win` → don't; slice instead (see ICP as dimension below).
- IF you need viability as a stratifier → see [viability.md](viability.md).

## Dimensions on `users_win_candidacy` (no join needed)

| Dimension | Coverage notes |
|---|---|
| `election_level` | ~64% non-NULL (2026-11; ~55% in 2026-05). Values: `city`, `county`, `state`, `federal`. **Large NULL bucket** — see [gotchas.md](gotchas.md). |
| `office_type` | HubSpot-sourced string. Common values: School Board, City Council, Mayor, Judge, State House (`m_civics.yaml:507-514`). |
| `campaign_state` | ~99% populated. |
| `campaign_party` | ⚠ **~47% populated, not ~95%** (re-verified 2026-11-12: 52.6% NULL across latest non-demo candidacies; first measured 2026-07-23, DATA-2153). Values are also fragmented across casing/format - `independent`/`Independent`, `nonpartisan`/`Non-partisan`, `green`/`Green Party`, `forward`/`Forward Party` - normalize (lowercase + strip ` Party`) before grouping as a cut. Never says Democrat or Republican (sign-up offers neither); for ballot party use `user_journey.candidacy_ran_as_major_party` / `candidacy_ballot_parties` (see "Who counts" in [outcomes.md](outcomes.md)). |
| `election_date`, `primary_election_date`, `general_election_date`, runoff dates | Per-stage dates. Preserve cycle separation — do NOT use `users_win_base.election_date` for outcome analyses (it's a `coalesce(next, last)` that leaks). |
| `is_pro` | Boolean, campaign-grain, **as-of-today**: it misses Pros who churned (Nov-2025 bucket: 752 Pro-at-election vs 421 Pro-today), so pair any point-in-time Pro count with it as a reference column. **For lifetime revenue, current subscription state and the best available first-Pro date at user grain, read `dbt.int__user_revenue_profile`** (`lifetime_paid_usd`, `subscription_status`, `pro_since` with `pro_since_source`); it reads Stripe charges rather than invoices, so it sees one-off and sales-led revenue. For behavioral cohorts prefer **ever-upgraded** (`int__amplitude_user_milestones.pro_upgrade_completed_at IS NOT NULL`, event live 2025-05-29+) over `is_pro`. The event is server-side (Stripe webhook), so ad blockers cannot drop it; about 9% of completers have no funnel events because they are comped or impersonated grants. It has a two-month gap in spring 2026; see the `pro_upgrade_complete` row in [gotchas.md](gotchas.md). Ever-upgraded surfaces churned ex-Pros the flag hides (522 in the Nov-2025 window; a dashboard-only Pro read moved 11% to 31%). Coverage is cohort-dependent: Pros undatable by any channel run ~21% of 2026-period current Pros but ~71% of Nov-2025 (comped or sales-granted Pro plus billing-email mismatch; only 21% of Nov-2025 Pros match any Stripe record vs 67% for 2026). The product DB stores no first-Pro timestamp (`isProUpdatedAt` is the LAST flip; backend fix DATA-2185, still in backlog); the one-off product-DB and Stripe recipes are worked in `analytics/projects/win_topline_reporting/topline_report.py`. Churn-dating floor: `Account - Pro Subscription Canceled` (2025-09-17+, in-product cancels only); Stripe intervals stay authoritative. |
| `is_incumbent` | Three-valued; on the mart since DATA-2491. ~65% populated on latest non-demo rows (2026-11-12). Use this for user-population shares, not the civics mart (see the "civics mart" row in [gotchas.md](gotchas.md)); civics-mart detail below. |
| `is_verified`, `is_demo`, `is_pledged`, `is_latest_version` | Quality / state flags. Default to `is_latest_version AND NOT is_demo`. |
| `icp_office_win`, `icp_office_serve`, `icp_win_supersize` | ICP flags. **Use as slicing dimensions, NOT filters** (per DATA-1935 resolved scope). Not the same as `mart_analytics.user_journey.is_serve_icp`, which is the Serve organization's ICP and is filled only for Serve users (null for nearly every Win-only user, as of 2026-11). For a Win user's Serve-office ICP, use `icp_office_serve` here. |
| `is_judicial`, `is_appointed` | Non-traditional office flags. Often correlated with NULL ICP / NULL `election_level`. |
| `l2_district_name`, `l2_district_type`, `voter_count` | L2 district context — already surfaced from `int__icp_offices`. Use these instead of joining L2 directly. `l2_district_type` classifies into **districted** (substring ward / commissioner_district / subdistrict, plus the school-board and board-of-education district types) vs **at-large** (whole-jurisdiction lists: city, township, village, borough, county, town district, school district variants, community college); blanks are unknown, never at-large. Validated by seats (districted 96% single-seat, at-large 63% multi-seat); mapping lives in `analytics/projects/win_power_users/win_power_users.py::classify_district_structure`. |
| Onboarding answers: `ballot_status`, `signup_goal` (**not on the mart**) | "Are you already on the ballot?" (`on-ballot` / `qualified-not-filed` / `considering` / `testing`) and "What do you most want help with?" are columns on the raw `raw.gp_api.campaign` since 2026-08-25, but `stg_gp_api__campaign` drops them. Read the raw column coalesced with `get_json_object(data, '$.onboarding.ballotStatus')` (pre-August answers live only in that archive; 539 rows on 2026-10-01). Asked at campaign onboarding since 2026-05-07, so most older accounts were never asked: bucket them separately and do not compare their rates to answerers. Amplitude carries the same answer as user property `candidateStage` (`filed` / `qualified` / `considering` / `testing`) and event `Onboarding V2 - Ballot Status Completed`. In the Nov-2026 cohort `on-ballot` and `qualified-not-filed` ran ~24% Pro, `considering` and `testing` ~2.5%: the useful split is committed vs exploring. |
| Manual office entry (**not on the mart**) | Candidates who type their office instead of picking it. In Amplitude, `officeLevel` on `Onboarding V2 - Office Completed` holds both the BallotReady level and the value `'manual'`, so a group-by on it gets a bogus category (omni #2115 added `officePath` from 2026-09-24). In the product DB, `details.raceId is null` on `stg_gp_api__campaign` tracks the manual share (6.6% to 12.5% a month, Jun-Sep 2026). Manual campaigns rarely carry a filing window (3% vs 85%) or partisan type (5% vs ~100%). |

## Dimensions requiring a join to `mart_civics.candidacy`

- `is_incumbent` on the civics mart (for candidacy-grain work; the user-population read is on `users_win_candidacy`, above). Three-valued. Since PR #773 (2026-08-11) BallotReady office-holder terms fill it where TechSpeed is silent, a BR term placing the person in the seat beats TS, and a hand-verified override table (`candidacy_incumbency_overrides`) wins outright; see `candidacy.sql`. 88 to 93% populated on 2025 and 2026 dated candidacies, 35% where the election date is missing, ~65% overall as of 2026-10.
- `is_open_seat` (BR > TS > DDHQ; NULL on BR-only)
- `is_partisan` (boolean)

## Account provenance (join to `dbt.stg_gp_api__user`)

**No longer available.** gp-api dropped `user.has_password` (omni #4611), and
`stg_gp_api__user` no longer has the column. The rest of this section records what the flag
meant and what the DATA-2239 and DATA-2247 work found. For channel today, use the HubSpot
sales-touch check described below, which works for accounts of any age.

`has_password` is the **signup-channel** dimension **for accounts created before 2026-04-01**, and
the strongest Win engagement predictor measured on that population (CV AUC 0.70 power, 0.79 touch;
ranked first in every subset where it varies). It is not on `users_win_candidacy` - join from the
gp-api user staging table on `user_id`:

```sql
left join goodparty_data_catalog.dbt.stg_gp_api__user us
  on cast(us.id as string) = cast(u.user_id as string)
```

- `false` = sales-created off a roster, `true` = self-signup. Roll to candidacy grain with
  `MAX(...)`, which is where the working set's `usr_has_password` comes from.
- **Dead as a channel marker from April 2026.** Signup moved to magic links, so every account created
  from 2026-05-01 onward has `has_password = false` regardless of how it arrived, and April 2026
  is the transition month (measured 2026-09-24: 0% of May to September 2026 signups carry a
  password; April runs ~50%; January to March ~80%; 2025 99.9%). A 2026-book cut that labels
  no-password accounts "sales-created" is mislabeling magic-link self-signups. For accounts
  created from 2026-04-01 onward, read channel from whether a dated HubSpot sales touch predates
  the account, which is the check the DATA-2239 audit used to validate the flag in the first
  place. Left-join `mart_analytics.prospects` on the product user id; `u` here is
  `users_win_candidacy`, which carries `user_created_at`:

  ```sql
  left join goodparty_data_catalog.mart_analytics.prospects pr
    on cast(pr.gp_user_id as string) = cast(u.user_id as string)
  -- sales-sourced when:
  --   pr.first_sales_touch_at is not null
  --   and cast(pr.first_sales_touch_at as date) < cast(u.user_created_at as date)
  ```

  Read the join result as three buckets, not two. **Sales-sourced**: a dated touch strictly before
  the signup day. **Not sales-sourced**: no `prospects` row at all, or a dated touch on or after
  the signup day, since a touch that follows the signup cannot have sourced it (sales reached a
  self-signup after the fact). **Undated**: a row whose `first_sales_touch_at` is NULL. The mart's gate admits contacts on Win-stage strings and
  pledge or opt-in flags that carry no timestamp, and those flags are set for ordinary
  self-signups by product automation, so an undated row is evidence of neither channel. The
  sentinel `9999-01-01` the mart uses inside its `least()` is stripped to NULL before
  materialization and never appears in the column. It must be a LEFT join: an inner join drops
  every organic self-signup from the denominator. Measured 2026-09-24 on latest-version, non-demo
  users created from May 2026 onward (N=2,224): 179 sales-sourced (8%); 507 not sales-sourced
  (23%), of which 334 have no row, 150 a dated touch after the signup day, and 23 a
  midnight-stamped HubSpot date on the signup day itself; 1,538 undated (69%). The 23 same-day
  cases land in not-sales-sourced deliberately: HubSpot lifecycle dates carry no time of day, so
  same-day ordering is unknowable, and the date cast keeps the definition identical to the
  audit's. Admin-created accounts also stopped in
  early 2026, so accounts from April onward are self-signups unless the check says otherwise.
- Clean as a stratifier: it was deliberately excluded from the corroboration model, so cutting by
  it is not restating a model input.
- Corroborated rows are 69.9% roster against the frame's 57.7%, so **any** corroboration-filtered
  read shifts channel mix and is partly a statement about acquisition rather than about candidates.
- Missingness on race-context fields tracks this dimension - see [gotchas.md](gotchas.md).
- Reference: `audit_haspw_provenance.py` (DATA-2239 provenance audit), `predictor_ranking.py`
  (DATA-2247 CV ranking).

## Upcoming / live election base

The standard "Win users with an election on or after date D" population. Resolve it one way:
take per-user `MAX(election_date)` over `is_latest_version AND NOT is_demo` candidacies,
**bounded to `[2020-01-01, 2050-01-01]`** (drops corrupt far-future dates — apply the same
bound to any per-stage date column you aggregate; see [gotchas.md](gotchas.md)), and keep
users whose bounded max is `>= D`. Use `election_date`
(the most-populated per-stage field), not `users_win_base.election_date` (the leaky coalesce).
Users with no in-range `election_date` (18,129 of 61,575 users, 29%, measured 2026-11-12) are
excluded by construction; they hold no activated users (see [engagement.md](engagement.md)). Note
that exclusion in the brief. This is the open-ended definition (any live/upcoming election,
including future cycles); a "current-cycle only" cut would instead cap the upper bound at the
cycle end.

## CaS support (`user_journey.is_cas_supported`)

"CaS-supported" means the HubSpot **company** property "CaS Onboarded" (`pa_onboarded`), agreed
with the CaS lead 2026-12-01. It is **not** "the HubSpot owner is on the CaS team": every Pro gets
a CaS owner, so the owner rule is much broader. Use `mart_analytics.user_journey.is_cas_supported`
(user grain, through the contact's company); do not rebuild it from owners or from the raw blob.

- **Values:** true / false where the user's HubSpot company is visible, null where it is not
  (no contact, or the contact has no synced company). Count nulls separately, not as false.
- **Size (prod, 2026-12-03):** 501 of 1,276 Win Pros flagged (39%); 1,039 of 60,469 non-Pro Win
  users. Exclude staff (`not is_internal`) as always.
- **Partly circular with activation.** The HubSpot workflow sets the flag on a CaS meeting **or** a
  booked voter campaign, and 57% of flagged, activated Pros flipped within a day of their first
  outreach (measured 2026-10-23). "Activation rate by CaS support" therefore overstates the CaS effect; say so, and
  prefer outcomes measured after the flag (retention, win rate) for a CaS comparison.
- **Current value, no date.** It can be reversed by hand, and there is no flip date in the
  warehouse (the company snapshot stopped at 2026-11-17 with the Airbyte extract).
- **Grain:** the flag lives on the company, so two accounts on one company share it. Count
  distinct companies when reconciling against a CaS export.
- **Monitoring, not uplift.** Everyone is invited to CaS; those who take the meeting are likely
  more motivated, so a gap between groups is not the effect of CaS.
- The journey dashboard's older "Campaign Success support" split (Win results, User lookup) still
  uses the owner rule; it is a different, broader population.

## ICP as dimension, not filter

`icp_office_win` flags candidacies for offices Win supports. Originally proposed as a population filter; resolved scope (DATA-1935, 2026-05-27) says **slice, don't filter** because:

- ICP=true candidacies are competitive races by definition — filtering removes the comparison baseline.
- Reporting unfiltered first characterizes the broader Win population.
- ICP=true cohort tends to show LOWER raw win rate than ICP=false (~53% vs ~63%) — likely because Win supports harder races. This pattern only surfaces with a slice, not a filter.

## Cross-references

- [joins.md](joins.md) — the candidacy join for incumbency/open-seat/partisan dimensions.
- [viability.md](viability.md) — viability bands as a stratifier.
- [gotchas.md](gotchas.md) — the NULL `election_level` bucket and civics classification lag.
