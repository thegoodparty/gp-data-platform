import base64
import json
from array import array
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests
import yaml
from include.custom_functions.ballotready_graphql import (
    AIRBYTE_FREEZE_AT,
    CANDIDACY_REFRESH_AFTER_DAYS,
    CANDIDACY_RESULT_LOOKBACK_DAYS,
    CANDIDACY_SELECTION,
    ELECTION_SELECTION,
    ENDORSEMENT_SELECTION,
    ENTITY_SPECS,
    FILING_PERIOD_SELECTION,
    GEOFENCE_SELECTION,
    INSERT_BATCH_SIZE,
    INSERT_COLUMNS,
    ISSUE_SELECTION,
    LISTING_SHRINK_FLOOR,
    MAX_INSERT_PARAM_CHARS,
    MEASURE_SELECTION,
    MTFCC_SELECTION,
    NORMALIZED_POSITION_SELECTION,
    OFFICE_HOLDER_SELECTION,
    PARTY_SELECTION,
    PERSON_SELECTION,
    PLACE_SELECTION,
    POSITION_ELECTION_FREQUENCY_SELECTION,
    POSITION_GEOFENCE_SELECTION,
    POSITION_SELECTION,
    POSITION_TO_PLACE_SELECTION,
    RACE_SELECTION,
    STANCE_SELECTION,
    UPDATED_AT_OVERLAP,
    WINDOW_SIZE,
    BisectCounter,
    EntitySpec,
    ExtractConfig,
    FetchedNode,
    RateLimiter,
    _redact,
    _row_param_chars,
    build_insert_rows,
    candidacy_worklist_sql,
    chunk_rows_for_insert,
    create_landing_table,
    encode_node_id,
    extract_entity,
    fetch_list,
    fetch_nodes,
    filing_period_worklist_sql,
    format_cursor_ts,
    geofence_worklist_sql,
    insert_rows,
    is_retryable_status,
    issue_worklist_sql,
    landing_table,
    make_session,
    measure_list_filters,
    normalized_position_worklist_sql,
    person_worklist_sql,
    position_election_frequency_worklist_sql,
    race_future_list_filters,
    race_list_filters,
    read_cursor,
    read_last_complete_size,
    read_last_completed,
    read_worklist,
    retry_wait_seconds,
    should_extract,
    updated_since_list_filters,
    validate_identifier,
)


def test_encode_node_id_uses_the_ballot_factory_global_id_format():
    encoded = encode_node_id("Candidacy", 12345)
    assert base64.b64decode(encoded).decode() == "gid://ballot-factory/Candidacy/12345"


def test_encode_node_id_varies_by_node_type():
    assert encode_node_id("Issue", 7) != encode_node_id("Geofence", 7)


class FakeClock:
    """A monotonic clock that only advances when sleep() is called."""

    def __init__(self):
        self.now = 0.0
        self.slept = []

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


def test_rate_limiter_spaces_calls_by_the_configured_interval():
    clock = FakeClock()
    limiter = RateLimiter(requests_per_second=2.0, sleep=clock.sleep, clock=clock.time)

    limiter.acquire()  # first call is free
    limiter.acquire()  # must wait 0.5s

    assert clock.slept == [pytest.approx(0.5)]


def test_rate_limiter_does_not_sleep_when_enough_time_has_passed():
    clock = FakeClock()
    limiter = RateLimiter(requests_per_second=2.0, sleep=clock.sleep, clock=clock.time)

    limiter.acquire()
    clock.now += 10.0
    limiter.acquire()

    assert clock.slept == []


def test_pause_for_holds_every_subsequent_acquire():
    """A 429 seen by one worker must stop all of them, not just the one that saw it."""
    clock = FakeClock()
    limiter = RateLimiter(requests_per_second=1000.0, sleep=clock.sleep, clock=clock.time)

    limiter.pause_for(30.0)
    limiter.acquire()

    assert clock.slept and clock.slept[0] == pytest.approx(30.0)


def test_rate_limiter_rejects_a_non_positive_rate():
    with pytest.raises(ValueError, match="requests_per_second"):
        RateLimiter(requests_per_second=0)


@pytest.mark.parametrize("status", [429, 500, 502, 503])
def test_retryable_statuses(status):
    assert is_retryable_status(status)


@pytest.mark.parametrize("status", [200, 400, 401, 403, 404, 422])
def test_non_retryable_statuses(status):
    assert not is_retryable_status(status)


def test_retry_wait_honors_a_well_formed_retry_after_header():
    assert retry_wait_seconds({"Retry-After": "12"}, attempt=0) == 12.0


def test_retry_wait_reads_retry_after_case_insensitively():
    assert retry_wait_seconds({"retry-after": "5"}, attempt=0) == 5.0


def test_retry_wait_caps_retry_after_at_max_backoff():
    assert retry_wait_seconds({"Retry-After": "9999"}, attempt=0, max_backoff=60.0) == 60.0


def test_retry_wait_falls_back_to_jittered_backoff_when_retry_after_is_garbage():
    # rng returns its upper bound so the growth is assertable.
    wait = retry_wait_seconds({"Retry-After": "soon"}, attempt=2, base_backoff=1.0, rng=lambda lo, hi: hi)
    assert wait == 4.0


def test_retry_wait_backoff_grows_with_the_attempt_number():
    rng = lambda lo, hi: hi  # noqa: E731
    waits = [retry_wait_seconds({}, attempt=n, base_backoff=1.0, rng=rng) for n in range(4)]
    assert waits == [1.0, 2.0, 4.0, 8.0]


def test_retry_wait_never_returns_a_negative_wait_for_a_negative_retry_after():
    wait = retry_wait_seconds({"Retry-After": "-5"}, attempt=0)
    assert wait >= 0.0


SELECTION = "... on Candidacy { databaseId id }"


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None):
        self.status_code = status_code
        self._body = body or {}
        self.headers = headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    """Returns queued responses in order and records the ids each call requested.

    A queued item that is an Exception instance is raised instead of returned,
    so a caller can simulate a network-level failure (ConnectionError, Timeout, ...)
    on a given call.
    """

    def __init__(self, responses):
        self._responses = list(responses)
        self.requested_id_counts = []
        self.requested_ids = []
        self.variables = []
        self.payloads = []

    def post(self, url, json, headers, timeout):
        self.payloads.append(json)
        self.variables.append(json["variables"])
        ids = json["variables"].get("ids", [])
        self.requested_id_counts.append(len(ids))
        self.requested_ids.append(ids)
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _ok(nodes):
    return FakeResponse(body={"data": {"nodes": nodes}})


def _limiter():
    return RateLimiter(requests_per_second=1000.0, sleep=lambda s: None, clock=lambda: 0.0)


def test_fetch_nodes_maps_results_positionally():
    session = FakeSession([_ok([{"databaseId": 11}, None, {"databaseId": 33}])])

    result = fetch_nodes([1, 2, 3], "Candidacy", SELECTION, "tok", _limiter(), session)

    assert result == [
        FetchedNode(requested_id=1, node={"databaseId": 11}),
        FetchedNode(requested_id=2, node=None),
        FetchedNode(requested_id=3, node={"databaseId": 33}),
    ]


def test_fetch_nodes_does_not_key_results_by_database_id():
    """databaseId need not equal the requested id, so position is the only safe mapping."""
    session = FakeSession([_ok([{"databaseId": 999}])])

    result = fetch_nodes([1], "Candidacy", SELECTION, "tok", _limiter(), session)

    assert result == [FetchedNode(requested_id=1, node={"databaseId": 999})]


def test_fetch_nodes_rejects_a_response_shifted_against_the_request():
    """A full-length but reordered response would land every later payload on the wrong id.

    The length check cannot see this, and mapping by databaseId to fix it would reintroduce
    the truncation blindness positional mapping exists to avoid. So it raises instead.
    """
    session = FakeSession([_ok([{"databaseId": 2}, {"databaseId": 3}, {"databaseId": 4}])])

    with pytest.raises(RuntimeError, match="out of request order"):
        fetch_nodes([1, 2, 3], "Candidacy", SELECTION, "tok", _limiter(), session)


def test_fetch_nodes_allows_a_database_id_that_was_not_requested():
    """Only an id from this same batch in the wrong position means a shift.

    A databaseId outside the requested set is the endpoint resolving an id to some other
    record, where positional mapping is still what we want, so it warns rather than raising.
    """
    session = FakeSession([_ok([{"databaseId": 999}, {"databaseId": 888}])])

    result = fetch_nodes([1, 2], "Candidacy", SELECTION, "tok", _limiter(), session)

    assert result == [
        FetchedNode(requested_id=1, node={"databaseId": 999}),
        FetchedNode(requested_id=2, node={"databaseId": 888}),
    ]


def test_fetch_nodes_counts_each_bisect():
    """A handled bisect is invisible otherwise, so a degraded run looks like a clean one."""
    session = FakeSession(
        [
            _ok([{"databaseId": 1}, {"databaseId": 2}]),  # 4 requested, 2 returned
            _ok([{"databaseId": 1}, {"databaseId": 2}]),
            _ok([{"databaseId": 3}, {"databaseId": 4}]),
        ]
    )
    bisects = BisectCounter()

    fetch_nodes([1, 2, 3, 4], "Candidacy", SELECTION, "tok", _limiter(), session, bisects=bisects)

    assert bisects.count == 1


def test_bisect_counter_starts_at_zero_and_accumulates():
    counter = BisectCounter()
    assert counter.count == 0
    counter.increment()
    counter.increment()
    assert counter.count == 2


def test_fetch_nodes_bisects_when_the_response_is_short():
    """A short array means silent truncation, so split and retry rather than lose rows."""
    session = FakeSession(
        [
            _ok([{"databaseId": 1}, {"databaseId": 2}]),  # 4 requested, 2 returned
            _ok([{"databaseId": 1}, {"databaseId": 2}]),  # first half
            _ok([{"databaseId": 3}, {"databaseId": 4}]),  # second half
        ]
    )

    result = fetch_nodes([1, 2, 3, 4], "Candidacy", SELECTION, "tok", _limiter(), session)

    assert [r.requested_id for r in result] == [1, 2, 3, 4]
    assert session.requested_id_counts == [4, 2, 2]
    # Pins which ids each recursive call actually sent, not just how many, so a
    # shuffled argument order in the recursive call (e.g. node_type swapped with
    # another positional arg) fails here instead of silently fetching wrong ids.
    assert session.requested_ids == [
        [encode_node_id("Candidacy", i) for i in [1, 2, 3, 4]],
        [encode_node_id("Candidacy", i) for i in [1, 2]],
        [encode_node_id("Candidacy", i) for i in [3, 4]],
    ]


def test_fetch_nodes_raises_when_a_single_id_request_is_still_short():
    session = FakeSession([_ok([])])

    with pytest.raises(RuntimeError, match="returned 0 nodes for 1 id"):
        fetch_nodes([1], "Candidacy", SELECTION, "tok", _limiter(), session)


def test_fetch_nodes_retries_a_429_and_pauses_every_worker():
    limiter = _limiter()
    paused = []
    limiter.pause_for = lambda s: paused.append(s)
    session = FakeSession([FakeResponse(429, headers={"Retry-After": "7"}), _ok([{"databaseId": 1}])])

    result = fetch_nodes([1], "Candidacy", SELECTION, "tok", limiter, session, sleep=lambda s: None)

    assert paused == [7.0]
    assert result == [FetchedNode(requested_id=1, node={"databaseId": 1})]


def test_fetch_nodes_retries_a_connection_error_then_succeeds():
    session = FakeSession([requests.exceptions.ConnectionError("boom"), _ok([{"databaseId": 1}])])

    result = fetch_nodes([1], "Candidacy", SELECTION, "tok", _limiter(), session, sleep=lambda s: None)

    assert result == [FetchedNode(requested_id=1, node={"databaseId": 1})]


def test_fetch_nodes_reraises_a_persistent_request_exception_after_max_retries():
    """The original exception is not propagated as-is; see the redaction tests below for why."""
    session = FakeSession([requests.exceptions.ConnectionError("boom")] * 3)

    with pytest.raises(RuntimeError, match="ConnectionError"):
        fetch_nodes(
            [1], "Candidacy", SELECTION, "tok", _limiter(), session, max_retries=2, sleep=lambda s: None
        )


def test_fetch_nodes_sleeps_between_network_exception_retries():
    """A retry must back off through the injected sleep, not hot-loop straight to the next attempt."""
    slept = []
    session = FakeSession([requests.exceptions.ConnectionError("boom"), _ok([{"databaseId": 1}])])

    fetch_nodes([1], "Candidacy", SELECTION, "tok", _limiter(), session, sleep=slept.append)

    assert len(slept) == 1
    assert slept[0] >= 0.0


def test_fetch_nodes_raises_on_graphql_errors():
    session = FakeSession([FakeResponse(body={"errors": [{"message": "nope"}]})])

    with pytest.raises(RuntimeError, match="CivicEngine GraphQL errors"):
        fetch_nodes([1], "Candidacy", SELECTION, "tok", _limiter(), session)


def test_fetch_nodes_sends_encoded_ids_and_a_bearer_token():
    captured = {}

    class CapturingSession(FakeSession):
        def post(self, url, json, headers, timeout):
            captured["url"] = url
            captured["ids"] = json["variables"]["ids"]
            captured["auth"] = headers["Authorization"]
            return super().post(url, json, headers, timeout)

    session = CapturingSession([_ok([{"databaseId": 1}])])
    fetch_nodes([42], "Issue", SELECTION, "tok", _limiter(), session)

    assert captured["url"] == "https://bpi.civicengine.com/graphql"
    assert captured["ids"] == [encode_node_id("Issue", 42)]
    assert captured["auth"] == "Bearer tok"


def test_redact_replaces_the_secret_with_a_placeholder():
    assert _redact("Authorization: Bearer test-token", "test-token") == "Authorization: Bearer ***"


def test_redact_replaces_every_occurrence():
    message = "test-token appears twice: test-token"
    assert _redact(message, "test-token") == "*** appears twice: ***"


def test_redact_leaves_the_message_unchanged_when_the_secret_is_empty():
    assert _redact("nothing to redact here", "") == "nothing to redact here"


def test_redact_leaves_the_message_unchanged_when_the_secret_is_none():
    assert _redact("nothing to redact here", None) == "nothing to redact here"


def test_fetch_nodes_strips_a_trailing_newline_from_the_token():
    captured = {}

    class CapturingSession(FakeSession):
        def post(self, url, json, headers, timeout):
            captured["auth"] = headers["Authorization"]
            return super().post(url, json, headers, timeout)

    session = CapturingSession([_ok([{"databaseId": 1}])])
    fetch_nodes([1], "Candidacy", SELECTION, "test-token\n", _limiter(), session)

    assert captured["auth"] == "Bearer test-token"


def test_fetch_nodes_strips_leading_and_trailing_spaces_from_the_token():
    captured = {}

    class CapturingSession(FakeSession):
        def post(self, url, json, headers, timeout):
            captured["auth"] = headers["Authorization"]
            return super().post(url, json, headers, timeout)

    session = CapturingSession([_ok([{"databaseId": 1}])])
    fetch_nodes([1], "Candidacy", SELECTION, "  test-token  ", _limiter(), session)

    assert captured["auth"] == "Bearer test-token"


@pytest.mark.parametrize("blank_token", ["", "   ", "\n", "\t\n "])
def test_fetch_nodes_rejects_an_empty_or_whitespace_only_token(blank_token):
    session = FakeSession([])

    with pytest.raises(ValueError, match="empty or missing"):
        fetch_nodes([1], "Candidacy", SELECTION, blank_token, _limiter(), session)


def test_fetch_nodes_failing_request_does_not_write_the_token_into_the_log(caplog):
    """Pins the leak: a header-validation-style failure must never put the raw token in
    the task log, even though the exception's own message would otherwise carry it.
    """
    token = "test-token-value"
    bad_header_error = requests.exceptions.InvalidHeader(
        f"Invalid leading whitespace, reserved character(s), or return character(s) "
        f"in header value: 'Bearer {token}\\n'"
    )
    session = FakeSession([bad_header_error, _ok([{"databaseId": 1}])])

    with caplog.at_level("WARNING"):
        result = fetch_nodes([1], "Candidacy", SELECTION, token, _limiter(), session, sleep=lambda s: None)

    assert result == [FetchedNode(requested_id=1, node={"databaseId": 1})]
    assert token not in caplog.text
    assert "InvalidHeader" in caplog.text


def test_fetch_nodes_exhausted_retries_does_not_leak_the_token_in_the_message():
    """The retry warnings are redacted, but the exception raised after giving up must be too."""
    token = "test-token-value"
    bad_header_error = requests.exceptions.InvalidHeader(
        f"Invalid leading whitespace, reserved character(s), or return character(s) "
        f"in header value: 'Bearer {token}\\n'"
    )
    session = FakeSession([bad_header_error] * 6)  # max_retries=5 -> 6 attempts

    with pytest.raises(RuntimeError) as exc_info:
        fetch_nodes([1], "Candidacy", SELECTION, token, _limiter(), session, sleep=lambda s: None)

    message = str(exc_info.value)
    assert token not in message
    # The original exception's type name is the clue that makes this debuggable at all.
    assert "InvalidHeader" in message


def test_fetch_nodes_exhausted_retries_suppresses_the_exception_chain():
    """`from exc` would still print the original (and its token) in the chained traceback."""
    session = FakeSession([requests.exceptions.ConnectionError("boom")] * 6)

    with pytest.raises(RuntimeError) as exc_info:
        fetch_nodes([1], "Candidacy", SELECTION, "tok", _limiter(), session, sleep=lambda s: None)

    raised = exc_info.value
    assert raised.__cause__ is None
    assert raised.__context__ is None or raised.__suppress_context__ is True


def test_fetch_nodes_exhausted_retries_writes_the_token_nowhere_in_the_log(caplog):
    token = "test-token-value"
    bad_header_error = requests.exceptions.InvalidHeader(
        f"Invalid leading whitespace, reserved character(s), or return character(s) "
        f"in header value: 'Bearer {token}\\n'"
    )
    session = FakeSession([bad_header_error] * 6)

    with caplog.at_level("WARNING"), pytest.raises(RuntimeError):
        fetch_nodes([1], "Candidacy", SELECTION, token, _limiter(), session, sleep=lambda s: None)

    assert token not in caplog.text


ALL_SELECTIONS = {
    "Candidacy": CANDIDACY_SELECTION,
    "Endorsement": ENDORSEMENT_SELECTION,
    "FilingPeriod": FILING_PERIOD_SELECTION,
    "Geofence": GEOFENCE_SELECTION,
    "Issue": ISSUE_SELECTION,
    "Measure": MEASURE_SELECTION,
    "NormalizedPosition": NORMALIZED_POSITION_SELECTION,
    "Party": PARTY_SELECTION,
    "Person": PERSON_SELECTION,
    "PositionElectionFrequency": POSITION_ELECTION_FREQUENCY_SELECTION,
    "Stance": STANCE_SELECTION,
    "Election": ELECTION_SELECTION,
    "Mtfcc": MTFCC_SELECTION,
    "Place": PLACE_SELECTION,
    "Position": POSITION_SELECTION,
    "PositionToPlace": POSITION_TO_PLACE_SELECTION,
    "Race": RACE_SELECTION,
    "OfficeHolder": OFFICE_HOLDER_SELECTION,
    "PositionGeofence": POSITION_GEOFENCE_SELECTION,
}


@pytest.mark.parametrize("name,selection", sorted(ALL_SELECTIONS.items()))
def test_every_selection_is_an_inline_fragment_with_balanced_braces(name, selection):
    assert selection.strip().startswith("... on "), f"{name} is not an inline fragment"
    assert selection.count("{") == selection.count("}"), f"{name} has unbalanced braces"


@pytest.mark.parametrize("name,selection", sorted(ALL_SELECTIONS.items()))
def test_no_selection_carries_the_outer_query_wrapper(name, selection):
    # _build_query supplies `query GetNodesBatch(...) { nodes(ids: $ids) { ... } }`.
    assert "query Get" not in selection, f"{name} still has the query wrapper"
    assert "nodes(ids:" not in selection, f"{name} still has the nodes() wrapper"


def _top_level_fields(selection: str) -> frozenset[str]:
    """Names of the fields directly inside the `... on Type { ... }` body.

    Ignores commented-out lines (`#...`) and anything nested inside a field's
    own `{ ... }` sub-selection or parenthesized arguments, so a dropped or added
    top-level field is caught but renaming something two levels deep is not.
    """
    live = "\n".join(line for line in selection.splitlines() if not line.strip().startswith("#"))
    body = live[live.index("{") + 1 : live.rindex("}")]

    fields = []
    depth = 0
    paren_depth = 0
    i = 0
    while i < len(body):
        char = body[i]
        if char == "{":
            depth += 1
            i += 1
        elif char == "}":
            depth -= 1
            i += 1
        elif char == "(":
            paren_depth += 1
            i += 1
        elif char == ")":
            paren_depth -= 1
            i += 1
        elif char.isalnum() or char == "_":
            j = i
            while j < len(body) and (body[j].isalnum() or body[j] == "_"):
                j += 1
            if depth == 0 and paren_depth == 0:
                fields.append(body[i:j])
            i = j
        else:
            i += 1
    return frozenset(fields)


# Complete top-level field set for each selection, verified against the dbt
# source it was copied from. A dropped, renamed, or newly added top-level
# field fails this even if it is buried among a dozen others.
EXPECTED_TOP_LEVEL_FIELDS = {
    "Measure": frozenset(
        {
            "arguments",
            "conSnippet",
            "createdAt",
            "databaseId",
            "election",
            "endorsements",
            "geoId",
            "hasUnknownBoundaries",
            "id",
            "issue",
            "mtfcc",
            "name",
            "party",
            "proSnippet",
            "state",
            "summary",
            "text",
            "title",
            "updatedAt",
        }
    ),
    "Candidacy": frozenset(
        {
            "candidate",
            "createdAt",
            "databaseId",
            "election",
            "endorsements",
            "id",
            "isCertified",
            "isHidden",
            "parties",
            "position",
            "race",
            "result",
            "stances",
            "updatedAt",
            "withdrawn",
        }
    ),
    "Endorsement": frozenset({"id", "databaseId", "endorsements"}),
    "FilingPeriod": frozenset(
        {"createdAt", "databaseId", "endOn", "id", "notes", "startOn", "type", "updatedAt"}
    ),
    "Geofence": frozenset(
        {"createdAt", "databaseId", "geoId", "id", "mtfcc", "updatedAt", "validFrom", "validTo"}
    ),
    "Issue": frozenset({"databaseId", "id", "key", "name", "pluginEnabled", "responseType", "rowOrder"}),
    "NormalizedPosition": frozenset({"databaseId", "description", "id", "issues", "mtfcc", "name"}),
    "Party": frozenset({"id", "databaseId", "parties"}),
    "Person": frozenset(
        {
            "bioText",
            "candidacies",
            "contacts",
            "createdAt",
            "databaseId",
            "degrees",
            "experiences",
            "firstName",
            "fullName",
            "id",
            "images",
            "lastName",
            "middleName",
            "nickname",
            "officeHolders",
            "slug",
            "suffix",
            "updatedAt",
            "urls",
        }
    ),
    "PositionElectionFrequency": frozenset(
        {"databaseId", "frequency", "id", "referenceYear", "seats", "validFrom", "validTo"}
    ),
    "Stance": frozenset({"id", "databaseId", "stances"}),
    # The six below are the columns Airbyte landed in airbyte_source.ballotready_api_*, so the
    # staging union never meets a column one side lacks. Race adds the uncertified roster alias.
    "Election": frozenset(
        {
            "candidateInformationPublishedAt",
            "createdAt",
            "databaseId",
            "defaultTimeZone",
            "electionDay",
            "id",
            "milestones",
            "name",
            "originalElectionDate",
            "raceCount",
            "slug",
            "state",
            "timezone",
            "updatedAt",
            "vipElections",
            "votingInformationPublishedAt",
        }
    ),
    "Mtfcc": frozenset({"databaseId", "id", "mtfcc", "name"}),
    "Place": frozenset(
        {
            "addresses",
            "canVoteInPrimaryWhen18ByGeneral",
            "contacts",
            "createdAt",
            "databaseId",
            "dissolved",
            "forms",
            "geoId",
            "hasVoteByMail",
            "id",
            "isPrintingEnabled",
            "isReceiverOfVoteByMailRequests",
            "mtfcc",
            "name",
            "primaryType",
            "registrationOptions",
            "slug",
            "state",
            "timezone",
            "updatedAt",
            "urls",
        }
    ),
    "Position": frozenset(
        {
            "appointed",
            "createdAt",
            "databaseId",
            "description",
            "electionFrequencies",
            "eligibilityRequirements",
            "employmentType",
            "filingAddress",
            "filingPhone",
            "filingRequirements",
            "geoId",
            "hasMajorityVotePrimary",
            "hasPrimary",
            "hasRankedChoiceGeneral",
            "hasRankedChoicePrimary",
            "hasUnknownBoundaries",
            "id",
            "issues",
            "judicial",
            "level",
            "maximumFilingFee",
            "minimumAge",
            "mtfcc",
            "mustBeRegisteredVoter",
            "mustBeResident",
            "mustHaveProfessionalExperience",
            "name",
            "normalizedPosition",
            "paperworkInstructions",
            "partisanType",
            "rankedChoiceMaxVotesGeneral",
            "rankedChoiceMaxVotesPrimary",
            "retention",
            "rowOrder",
            "runningMateStyle",
            "salary",
            "seats",
            "selectionsAllowed",
            "slug",
            "staggeredTerm",
            "state",
            "subAreaName",
            "subAreaValue",
            "tier",
            "updatedAt",
        }
    ),
    "PositionToPlace": frozenset({"createdAt", "databaseId", "id", "places", "updatedAt"}),
    "PositionGeofence": frozenset({"databaseId", "geofences", "id", "updatedAt"}),
    # Every field the S3 office-holder file carried that the API has, plus the term flags.
    "OfficeHolder": frozenset(
        {
            "addresses",
            "contacts",
            "createdAt",
            "databaseId",
            "endAt",
            "id",
            "isAppointed",
            "isCurrent",
            "isOffCycle",
            "isVacant",
            "officeTitle",
            "parties",
            "person",
            "position",
            "specificity",
            "startAt",
            "totalYearsInOffice",
            "updatedAt",
            "urls",
        }
    ),
    "Race": frozenset(
        {
            "candidacies",
            "candidaciesIncludingUncertified",
            "createdAt",
            "databaseId",
            "election",
            "filingPeriods",
            "id",
            "isDisabled",
            "isPartisan",
            "isPrimary",
            "isRecall",
            "isRunoff",
            "isUnexpired",
            "position",
            "seats",
            "updatedAt",
        }
    ),
}


@pytest.mark.parametrize("name,selection", sorted(ALL_SELECTIONS.items()))
def test_selection_top_level_fields_match_the_replaced_model_exactly(name, selection):
    assert _top_level_fields(selection) == EXPECTED_TOP_LEVEL_FIELDS[name]


def test_stance_selection_keeps_the_nested_issue_reference():
    # The issue worklist reads issue ids back out of landed stance payloads.
    assert "stances" in STANCE_SELECTION
    assert "issue" in STANCE_SELECTION


def test_entity_spec_is_frozen():
    spec = EntitySpec("issue", "Issue", ISSUE_SELECTION, 100, lambda **kwargs: "")
    with pytest.raises(FrozenInstanceError):
        spec.name = "other"


def test_entity_spec_carries_its_fields():
    builder = lambda **kwargs: "sql"  # noqa: E731
    spec = EntitySpec("issue", "Issue", ISSUE_SELECTION, 100, builder)
    assert (spec.name, spec.node_type, spec.batch_size) == ("issue", "Issue", 100)
    assert spec.worklist_sql is builder


def test_entity_spec_reads_tables_defaults_to_empty():
    spec = EntitySpec("issue", "Issue", ISSUE_SELECTION, 100, lambda **kwargs: "")
    assert spec.reads_tables == ()


def test_landing_table_is_backtick_qualified():
    assert landing_table("cat", "sch", "issue") == "`cat`.`sch`.`ballotready_issue_raw`"


def test_landing_table_names_follow_the_entity():
    assert landing_table("c", "s", "position_election_frequency").endswith(
        "`ballotready_position_election_frequency_raw`"
    )


class FakeCursor:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    def execute(self, sql, parameters=None):
        self.executed.append((sql, parameters))

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class FakeConnection:
    def __init__(self, rows):
        self._cursor = FakeCursor(rows)

    def cursor(self, *args, **kwargs):
        return self._cursor


def test_validate_identifier_accepts_a_plain_name():
    assert validate_identifier("catalog", "goodparty_data_catalog") == "goodparty_data_catalog"


@pytest.mark.parametrize("bad", ["has space", "has-dash", "has`tick", "drop;table", ""])
def test_validate_identifier_rejects_anything_that_is_not_a_bare_identifier(bad):
    with pytest.raises(ValueError, match="catalog"):
        validate_identifier("catalog", bad)


def test_read_cursor_returns_none_when_the_landing_table_is_empty():
    assert read_cursor(FakeConnection([]), "cat", "sch", "issue") == (None, None)


def test_read_cursor_returns_the_highest_landed_pair():
    landed = datetime(2026, 8, 1, 12, 0, 0)
    assert read_cursor(FakeConnection([(landed, 99)]), "cat", "sch", "issue") == (landed, 99)


def test_format_cursor_ts_accepts_a_naive_datetime():
    assert format_cursor_ts(datetime(2026, 8, 1, 9, 0, 0)) == "2026-08-01 09:00:00.000000"


def test_format_cursor_ts_accepts_an_iso_8601_string_identically_to_the_equivalent_datetime():
    assert format_cursor_ts("2026-08-01T09:00:00") == format_cursor_ts(datetime(2026, 8, 1, 9, 0, 0))


def test_format_cursor_ts_normalizes_a_timezone_aware_string_the_same_as_the_equivalent_datetime():
    aware = datetime(2026, 8, 1, 9, 0, 0, tzinfo=timezone(timedelta(hours=-4)))
    assert format_cursor_ts("2026-08-01T09:00:00-04:00") == format_cursor_ts(aware)


def test_format_cursor_ts_raises_a_clear_error_on_an_unparseable_string():
    """A regression from AttributeError (the original bug) to a clean, actionable ValueError."""
    with pytest.raises(ValueError, match="not a valid ISO-8601 timestamp"):
        format_cursor_ts("not-a-timestamp")


# Every entity except issue pages its worklist by the same keyset cursor, so the ordering,
# predicate and identifier-validation assertions belong to all of them at once.
KEYED_BUILDERS = [
    candidacy_worklist_sql,
    geofence_worklist_sql,
    filing_period_worklist_sql,
    normalized_position_worklist_sql,
    position_election_frequency_worklist_sql,
]


@pytest.fixture(params=KEYED_BUILDERS, ids=lambda builder: builder.__name__)
def keyed_builder(request):
    """Every builder takes the same call; candidacy and geofence need source_schema, since they read
    landing tables, and the rest accept and ignore it."""
    builder = request.param

    def call(catalog, dbt_schema, **kwargs):
        kwargs.setdefault("source_schema", "src")
        return builder(catalog, dbt_schema, **kwargs)

    call.__name__ = builder.__name__
    return call


def test_keyed_worklist_orders_by_the_keyset_pair(keyed_builder):
    sql = keyed_builder("cat", "dbt", after_changed_at=None, after_source_id=None)
    assert "ORDER BY source_changed_at ASC, source_id ASC" in sql


def test_keyed_worklist_emits_a_keyset_predicate_when_a_cursor_is_present(keyed_builder):
    sql = keyed_builder("cat", "dbt", after_changed_at="2026-08-01 12:00:00.000000", after_source_id=99)
    assert "source_changed_at > TIMESTAMP '2026-08-01 12:00:00.000000'" in sql
    assert "source_changed_at = TIMESTAMP '2026-08-01 12:00:00.000000' AND source_id > 99" in sql


def test_keyed_worklist_collapses_to_one_row_per_id(keyed_builder):
    sql = keyed_builder("cat", "dbt", after_changed_at=None, after_source_id=None)
    assert "max(source_changed_at) AS source_changed_at" in sql
    assert "GROUP BY source_id" in sql


def test_keyed_worklist_pushes_the_cursor_floor_below_the_group_by(keyed_builder):
    """The floor keeps the aggregate off the whole source table on an incremental run.

    It cannot change the result: an id whose max is at or above the cursor keeps that max,
    and one whose max is below it is dropped by the outer predicate anyway. `>=`, not `>`,
    because rows at the cursor timestamp can still belong to ids above it.
    """
    sql = keyed_builder("cat", "dbt", after_changed_at="2026-08-01 12:00:00.000000", after_source_id=99)
    floor = "source_changed_at >= TIMESTAMP '2026-08-01 12:00:00.000000'"
    assert floor in sql
    assert sql.index(floor) < sql.index("GROUP BY source_id")


@pytest.mark.parametrize(
    "catalog,dbt_schema,expected",
    [("cat; drop table x", "dbt", "catalog"), ("cat", "dbt; drop table x", "dbt_schema")],
)
def test_keyed_worklist_rejects_an_injected_identifier(keyed_builder, catalog, dbt_schema, expected):
    if keyed_builder.__name__ == "geofence_worklist_sql" and expected == "dbt_schema":
        pytest.skip("geofence reads only its landing table, so no dbt schema is interpolated")
    with pytest.raises(ValueError, match=expected):
        keyed_builder(catalog, dbt_schema, after_changed_at=None, after_source_id=None)


@pytest.mark.parametrize(
    "after_changed_at,after_source_id",
    [(None, None), ("2026-08-01 12:00:00.000000", None), (None, 99)],
)
def test_keyed_worklist_treats_a_partial_cursor_as_no_cursor(
    keyed_builder, after_changed_at, after_source_id
):
    """Only one half of the pair supplied degrades to a full sweep, not an error."""
    sql = keyed_builder("cat", "dbt", after_changed_at=after_changed_at, after_source_id=after_source_id)
    assert "TIMESTAMP '" not in sql


CURSOR_TS = "2026-08-01 12:00:00.000000"
X_LANDING = "`cat`.`src`.`ballotready_x_raw`"


def test_keyed_worklist_requests_ids_never_landed_regardless_of_the_cursor(keyed_builder):
    """A row first delivered with timestamps already behind the cursor is otherwise never requested,
    which is how candidacies BallotReady added to its weekly export days after creating them went
    unfetched by the thousand. The anti-join against the entity's own landing table is the shape
    issue_worklist_sql already uses.
    """
    sql = keyed_builder(
        "cat",
        "dbt",
        source_schema="src",
        own_landing_table=X_LANDING,
        after_changed_at=CURSOR_TS,
        after_source_id=99,
    )
    assert f"NOT EXISTS (SELECT 1 FROM {X_LANDING} landed WHERE landed.requested_id = scan.source_id)" in sql
    # Appended to the keyed page rather than filtered by it, and the union is what gets ordered.
    assert "FROM unseen WHERE NOT (" in sql
    assert sql.rstrip().endswith("ORDER BY source_changed_at ASC, source_id ASC")


def test_keyed_worklist_unseen_branch_is_not_floored_at_the_cursor(keyed_builder):
    """A cursor floor is exactly what would hide a straggler, so the unseen scan runs without any:
    neither the source_changed_at floor _keyed_worklist pushes below its GROUP BY nor, for candidacy,
    the r.updated_at floor pushed into the roster explode. A race row that reaches Airbyte after the
    cursor has passed its updated_at is the same late arrival as a late feed row.
    """
    sql = keyed_builder(
        "cat",
        "dbt",
        source_schema="src",
        own_landing_table=X_LANDING,
        after_changed_at=CURSOR_TS,
        after_source_id=99,
    )
    unseen = sql[sql.index("unseen AS (") :]
    unseen = unseen[: unseen.index("GROUP BY source_id")]
    assert ">= TIMESTAMP" not in unseen


def test_keyed_worklist_omits_the_unseen_branch_without_a_landing_table(keyed_builder):
    sql = keyed_builder("cat", "dbt", after_changed_at=CURSOR_TS, after_source_id=99)
    assert "unseen AS (" not in sql
    assert "NOT EXISTS" not in sql


def test_keyed_worklist_omits_the_unseen_branch_on_a_full_sweep(keyed_builder):
    """With no cursor the keyed page already lists every discoverable id; the anti-join is pure cost."""
    sql = keyed_builder(
        "cat",
        "dbt",
        source_schema="src",
        own_landing_table=X_LANDING,
        after_changed_at=None,
        after_source_id=None,
    )
    assert "unseen AS (" not in sql


def test_filing_period_worklist_explodes_filing_periods():
    """Filing period ids only exist nested in each race's filing_periods array."""
    sql = filing_period_worklist_sql("cat", "dbt", after_changed_at=None, after_source_id=None)
    assert "stg_airbyte_source__ballotready_api_race" in sql
    assert "LATERAL VIEW explode(filing_periods) AS filing_period" in sql
    assert "filing_period.databaseId" in sql


def test_normalized_position_worklist_reads_the_struct_without_exploding():
    sql = normalized_position_worklist_sql("cat", "dbt", after_changed_at=None, after_source_id=None)
    assert "stg_airbyte_source__ballotready_api_position" in sql
    assert "normalized_position.databaseId" in sql
    assert "LATERAL VIEW" not in sql


def test_position_election_frequency_worklist_explodes_election_frequencies():
    sql = position_election_frequency_worklist_sql("cat", "dbt", after_changed_at=None, after_source_id=None)
    assert "stg_airbyte_source__ballotready_api_position" in sql
    assert "LATERAL VIEW explode(election_frequencies) AS election_frequency" in sql
    assert "election_frequency.databaseId" in sql


def test_should_extract_runs_every_entity_when_none_are_requested():
    """An empty list is what a scheduled run passes, so a regression here silently does nothing."""
    assert all(should_extract(name, []) for name in ENTITY_SPECS)


def test_should_extract_runs_only_the_requested_entities():
    assert should_extract("issue", ["issue"]) is True
    assert should_extract("party", ["issue"]) is False


def test_should_extract_raises_on_an_unknown_name_rather_than_no_opping_everything():
    with pytest.raises(ValueError, match="candidacies"):
        should_extract("party", ["candidacies"])


def test_should_extract_names_every_unknown_entity_in_order():
    with pytest.raises(ValueError) as exc_info:
        should_extract("party", ["zzz_unknown", "aaa_unknown"])
    assert "['aaa_unknown', 'zzz_unknown']" in str(exc_info.value)


def test_should_extract_raises_before_deciding_to_skip():
    """`party` is not requested, so it would skip, but an unknown name must still fail loudly."""
    with pytest.raises(ValueError, match="bogus"):
        should_extract("party", ["bogus"])


def test_the_two_position_builders_key_off_different_fields():
    """Their specs used to be bound with functools.partial, which is easy to cross by hand."""
    normalized = normalized_position_worklist_sql("cat", "dbt", after_changed_at=None, after_source_id=None)
    frequencies = position_election_frequency_worklist_sql(
        "cat", "dbt", after_changed_at=None, after_source_id=None
    )
    assert "normalized_position.databaseId" in normalized
    assert "normalized_position.databaseId" not in frequencies
    assert "election_frequency.databaseId" in frequencies
    assert "election_frequency.databaseId" not in normalized


def test_issue_worklist_reads_issue_ids_out_of_landed_stance_payloads():
    sql = issue_worklist_sql("cat", "dbt", source_schema="src")
    assert "ballotready_stance_raw" in sql
    assert "payload" in sql


def test_issue_worklist_excludes_ids_already_landed():
    sql = issue_worklist_sql("cat", "dbt", source_schema="src")
    assert "ballotready_issue_raw" in sql
    assert "NOT EXISTS" in sql or "LEFT ANTI" in sql


def test_issue_worklist_correlates_the_anti_join_on_matching_ids():
    """Pin both the exact correlation predicate and which table it excludes against.

    A swapped correlation (e.g. comparing a column to itself) would make the
    anti-join a permanent no-op, or pointing it at the wrong table would make it
    exclude nothing real; either regression would still pass a substring check
    that only looks for "NOT EXISTS" and the table name somewhere in the SQL.
    """
    sql = issue_worklist_sql("cat", "dbt", source_schema="src")
    issue_table = landing_table("cat", "src", "issue")
    correlation = (
        f"NOT EXISTS (SELECT 1 FROM {issue_table} landed WHERE landed.requested_id = referenced.source_id)"
    )
    assert correlation in sql
    assert "SELECT source_id, current_timestamp() AS source_changed_at FROM referenced" in sql


def test_issue_worklist_rejects_an_injected_source_schema():
    with pytest.raises(ValueError, match="source_schema"):
        issue_worklist_sql("cat", "dbt", source_schema="src; drop table x")


def test_issue_worklist_requires_source_schema():
    """Issue ids only exist in the landed stance table; there is no safe default schema."""
    with pytest.raises(ValueError, match="source_schema"):
        issue_worklist_sql("cat", "dbt")


def test_issue_worklist_excludes_null_payloads():
    """A null payload records an id the API returned nothing for; it has no stances to read."""
    sql = issue_worklist_sql("cat", "dbt", source_schema="src")
    assert "payload IS NOT NULL" in sql


def test_issue_worklist_accepts_the_full_uniform_kwarg_set():
    """A later task calls every worklist builder identically, without branching on entity name."""
    sql = issue_worklist_sql(
        "cat",
        "dbt",
        source_schema="src",
        after_changed_at="2026-08-01 12:00:00.000000",
        after_source_id=99,
    )
    assert "ballotready_stance_raw" in sql
    assert "2026-08-01" not in sql


def test_person_worklist_reads_person_ids_out_of_landed_candidacy_payloads():
    """Persons carry no feed of their own; their ids only exist inside fetched Candidacy nodes."""
    sql = person_worklist_sql("cat", "dbt", source_schema="src")
    assert "ballotready_candidacy_raw" in sql
    assert "$.candidate.databaseId" in sql


def test_person_worklist_keys_off_the_freshest_referencing_candidacy():
    """Many candidacies share one person, so the freshest of them decides its due time.

    This is the gate the int__ballotready_person model uses today, expressed as the same
    grouped max every other keyed worklist uses.
    """
    sql = person_worklist_sql("cat", "dbt", source_schema="src")
    assert "max(source_changed_at) AS source_changed_at" in sql
    assert "GROUP BY source_id" in sql


def test_person_worklist_requires_a_source_schema():
    with pytest.raises(ValueError, match="source_schema"):
        person_worklist_sql("cat", "dbt")


def test_person_worklist_rejects_an_injected_source_schema():
    with pytest.raises(ValueError, match="source_schema"):
        person_worklist_sql("cat", "dbt", source_schema="src; drop table x")


def test_person_worklist_skips_unresolved_candidacies():
    """A null payload is an id BallotReady returned nothing for; it carries no person."""
    sql = person_worklist_sql("cat", "dbt", source_schema="src")
    assert "payload IS NOT NULL" in sql


def test_person_worklist_filters_null_ids_after_the_cast_like_issue():
    """Verifies the post-cast null filter is present and positioned after the cast.

    On this warehouse (ANSI mode), a malformed databaseId raises CAST_INVALID_INPUT
    rather than producing a null, so this filter is defence-in-depth and consistency
    with issue_worklist_sql, not protection against a failure mode that occurs today.
    """
    sql = person_worklist_sql("cat", "dbt", source_schema="src")
    cast_index = sql.index("cast(get_json_object")
    guard_index = sql.index("source_id IS NOT NULL")
    assert guard_index > cast_index


def test_person_worklist_pages_by_the_keyset_cursor():
    sql = person_worklist_sql(
        "cat",
        "dbt",
        source_schema="src",
        after_changed_at="2026-08-01 12:00:00.000000",
        after_source_id=42,
    )
    assert "source_changed_at > TIMESTAMP '2026-08-01 12:00:00.000000'" in sql
    assert "source_changed_at = TIMESTAMP '2026-08-01 12:00:00.000000' AND source_id > 42" in sql
    assert "ORDER BY source_changed_at ASC, source_id ASC" in sql


def test_person_worklist_requests_never_landed_persons_against_its_own_landing_table():
    """Persons are discovered from landed candidacy payloads, so the scan reads the candidacy
    landing table while the never-landed check must run against the person landing table. Without
    it, a straggler candidacy lands with its old timestamp and its person is skipped a second time.
    """
    person_landing = "`cat`.`src`.`ballotready_person_raw`"
    sql = person_worklist_sql(
        "cat",
        "dbt",
        source_schema="src",
        own_landing_table=person_landing,
        after_changed_at=CURSOR_TS,
        after_source_id=42,
    )
    assert (
        f"NOT EXISTS (SELECT 1 FROM {person_landing} landed WHERE landed.requested_id = scan.source_id)"
        in sql
    )
    assert "`cat`.`src`.`ballotready_candidacy_raw`" in sql


EXPECTED_ENTITIES = {
    "candidacy",
    "election",
    "endorsement",
    "filing_period",
    "geofence",
    "issue",
    "measure",
    "mtfcc",
    "normalized_position",
    "office_holder",
    "party",
    "person",
    "place",
    "position",
    "position_election_frequency",
    "position_geofence",
    "position_to_place",
    "race",
    "race_future",
    "stance",
}


def test_registry_covers_exactly_the_expected_entities():
    assert set(ENTITY_SPECS) == EXPECTED_ENTITIES


# issue and person are the two entities whose worklists read another entity's landing table
# (stance and candidacy respectively); every other entity's worklist reads only dbt staging
# models. Spelled out per-entity, rather than just asserting those two values, so a future
# entity added here without a reads_tables decision fails loudly instead of silently
# defaulting to ().
EXPECTED_READS_TABLES: dict[str, tuple[str, ...]] = {
    "candidacy": ("race",),
    "party": ("race", "candidacy"),
    "stance": ("race", "candidacy"),
    "endorsement": ("race", "candidacy"),
    "geofence": ("position_geofence",),
    "filing_period": (),
    "normalized_position": (),
    "person": ("candidacy",),
    "position_election_frequency": (),
    "issue": ("stance",),
    "measure": (),
    "election": (),
    "mtfcc": (),
    "place": (),
    "position": (),
    "position_to_place": (),
    "race": (),
    "race_future": (),
    "position_geofence": (),
    "office_holder": (),
}


def test_expected_reads_tables_covers_the_whole_registry():
    assert set(EXPECTED_READS_TABLES) == set(ENTITY_SPECS)


@pytest.mark.parametrize("entity,expected", sorted(EXPECTED_READS_TABLES.items()))
def test_registry_declares_reads_tables_explicitly(entity, expected):
    assert ENTITY_SPECS[entity].reads_tables == expected


def test_every_spec_ships_at_a_proven_page_size():
    """100 is proven against the endpoint; raising it needs the probe. position_to_place pages at 10
    because resolving places costs about a second per position and 100 times out."""
    sizes = {name: s.batch_size for name, s in ENTITY_SPECS.items()}
    assert sizes.pop("position_to_place") == 10
    assert set(sizes.values()) == {100}


LIST_ENTITIES = {
    "measure",
    "election",
    "mtfcc",
    "office_holder",
    "place",
    "position",
    "position_geofence",
    "position_to_place",
    "race",
    "race_future",
}
WORKLIST_ENTITIES = EXPECTED_ENTITIES - LIST_ENTITIES


@pytest.mark.parametrize("entity", sorted(EXPECTED_ENTITIES))
def test_every_spec_has_a_selection_and_exactly_one_mode(entity):
    spec = ENTITY_SPECS[entity]
    assert spec.selection.strip()
    assert (spec.worklist_sql is None) != (spec.list_root is None)


@pytest.mark.parametrize("entity", sorted(EXPECTED_ENTITIES))
def test_every_spec_key_matches_its_name(entity):
    assert ENTITY_SPECS[entity].name == entity


def test_candidacy_keyed_entities_share_the_candidacy_node_type():
    for entity in ("candidacy", "party", "stance", "endorsement"):
        assert ENTITY_SPECS[entity].node_type == "Candidacy"


def test_node_types_match_the_ballotready_object_names():
    assert ENTITY_SPECS["geofence"].node_type == "Geofence"
    assert ENTITY_SPECS["issue"].node_type == "Issue"
    assert ENTITY_SPECS["filing_period"].node_type == "FilingPeriod"
    assert ENTITY_SPECS["normalized_position"].node_type == "NormalizedPosition"
    assert ENTITY_SPECS["position_election_frequency"].node_type == "PositionElectionFrequency"


@pytest.mark.parametrize("entity", sorted(WORKLIST_ENTITIES))
def test_every_worklist_builder_accepts_the_uniform_signature(entity):
    """Every builder is called the same way, so the task body needs no branch.

    issue_worklist_sql and person_worklist_sql both raise ValueError when source_schema is
    missing, so it is passed here alongside the cursor kwargs.
    """
    sql = ENTITY_SPECS[entity].worklist_sql(
        "cat",
        "dbt",
        source_schema="src",
        own_landing_table=landing_table("cat", "src", entity),
        after_changed_at=None,
        after_source_id=None,
    )
    assert isinstance(sql, str) and sql.strip()


CHANGED = {1: datetime(2026, 8, 1, 9, 0, 0), 2: datetime(2026, 8, 1, 10, 0, 0)}


def _row_dict(row: tuple) -> dict:
    return dict(zip(INSERT_COLUMNS, row, strict=True))


def test_build_insert_rows_includes_one_row_per_requested_id_including_misses():
    fetched = [FetchedNode(1, {"databaseId": 11, "id": "abc"}), FetchedNode(2, None)]

    rows = build_insert_rows(fetched, CHANGED, "2026-08-25T00:00:00", "run-1")

    assert [row[0] for row in rows] == [1, 2]
    miss = _row_dict(rows[1])
    assert miss["payload"] is None
    assert miss["node_id"] is None
    assert miss["database_id"] is None


def test_build_insert_rows_stores_the_payload_as_a_json_string():
    fetched = [FetchedNode(1, {"databaseId": 11, "id": "abc"})]

    row = _row_dict(build_insert_rows(fetched, CHANGED, "2026-08-25T00:00:00", "run-1")[0])

    assert json.loads(row["payload"]) == {"databaseId": 11, "id": "abc"}
    assert row["database_id"] == 11
    assert row["node_id"] == "abc"


def test_build_insert_rows_carries_the_source_changed_at_that_put_the_id_on_the_worklist():
    row = _row_dict(build_insert_rows([FetchedNode(2, None)], CHANGED, "2026-08-25T00:00:00", "run-1")[0])
    assert row["source_changed_at"] == "2026-08-01 10:00:00.000000"


def test_build_insert_rows_stamps_the_run_and_extraction_time():
    row = _row_dict(build_insert_rows([FetchedNode(1, {})], CHANGED, "2026-08-25T00:00:00", "run-1")[0])
    assert row["dag_run_id"] == "run-1"
    assert row["extracted_at"] == "2026-08-25T00:00:00"


def test_build_insert_rows_of_no_fetched_is_empty():
    assert build_insert_rows([], CHANGED, "2026-08-25T00:00:00", "run-1") == []


def test_build_insert_rows_empty_dict_node_is_a_hit_not_a_miss():
    """An empty dict is a hit; node is None is the miss."""
    row = _row_dict(build_insert_rows([FetchedNode(1, {})], CHANGED, "2026-08-25T00:00:00", "run-1")[0])
    assert row["payload"] is not None
    assert row["node_id"] is None
    assert row["database_id"] is None


def test_build_insert_rows_accepts_string_valued_changed_at_without_raising():
    """Regression test: a STRING-typed staging column previously reached format_cursor_ts as a
    str and raised AttributeError on .tzinfo (see format_cursor_ts). build_insert_rows must
    handle string values in changed_at_by_id cleanly.
    """
    changed_at_by_id = {1: "2026-08-01T09:00:00", 2: "2026-08-01T10:00:00"}
    fetched = [FetchedNode(1, {"databaseId": 11, "id": "abc"}), FetchedNode(2, None)]

    rows = build_insert_rows(fetched, changed_at_by_id, "2026-08-25T00:00:00", "run-1")

    assert _row_dict(rows[0])["source_changed_at"] == "2026-08-01 09:00:00.000000"
    assert _row_dict(rows[1])["source_changed_at"] == "2026-08-01 10:00:00.000000"


def test_create_landing_table_is_idempotent_and_fully_qualified():
    connection = FakeConnection([])
    create_landing_table(connection, "cat", "sch", "stance")
    sql = connection.cursor().executed[-1][0]
    assert "CREATE TABLE IF NOT EXISTS `cat`.`sch`.`ballotready_stance_raw`" in sql


def test_landing_table_declares_every_contract_column():
    connection = FakeConnection([])
    create_landing_table(connection, "cat", "sch", "stance")
    sql = connection.cursor().executed[-1][0]
    for column in (
        "requested_id",
        "node_id",
        "database_id",
        "payload",
        "source_changed_at",
        "extracted_at",
        "loaded_at",
        "dag_run_id",
    ):
        assert column in sql


_INSERT_ROW = (1, "abc", 11, '{"a": 1}', "2026-08-01 00:00:00.000000", "2026-08-25T00:00:00", "run-1")


def test_insert_rows_binds_parameters_and_casts_timestamps():
    connection = FakeConnection([])

    insert_rows(connection, "cat", "sch", "stance", [_INSERT_ROW])

    sql, parameters = connection.cursor().executed[-1]
    assert "INSERT INTO `cat`.`sch`.`ballotready_stance_raw`" in sql
    assert "cast(:source_changed_at_0 AS TIMESTAMP)" in sql
    assert "cast(:extracted_at_0 AS TIMESTAMP)" in sql
    assert "current_timestamp()" in sql
    assert parameters["requested_id_0"] == 1
    assert parameters["source_changed_at_0"] == "2026-08-01 00:00:00.000000"
    assert parameters["dag_run_id_0"] == "run-1"


def test_insert_rows_rejects_an_injected_schema():
    with pytest.raises(ValueError, match="schema"):
        insert_rows(FakeConnection([]), "cat", "sch; drop table x", "stance", [_INSERT_ROW])


def test_insert_rows_of_no_rows_executes_nothing():
    connection = FakeConnection([])
    insert_rows(connection, "cat", "sch", "stance", [])
    assert connection.cursor().executed == []


def test_insert_rows_chunks_at_insert_batch_size():
    """The row cap is the secondary bound, kept so a window of tiny rows cannot produce one
    enormous statement. MAX_INSERT_PARAM_CHARS is the primary one (see the test below).
    """
    connection = FakeConnection([])
    rows = [
        (i, None, None, None, "2026-08-01 00:00:00.000000", "2026-08-25T00:00:00", "run-1")
        for i in range(INSERT_BATCH_SIZE + 1)
    ]

    insert_rows(connection, "cat", "sch", "stance", rows)

    executed = connection.cursor().executed
    assert len(executed) == 2  # one full chunk, one with the single remaining row
    assert executed[0][0].count("(:requested_id_") == INSERT_BATCH_SIZE
    assert executed[1][0].count("(:requested_id_") == 1


def test_row_param_chars_counts_none_as_zero():
    assert _row_param_chars((None, None, None)) == 0
    assert _row_param_chars((1, None, "ab")) == len("1") + len("ab")


def test_chunk_rows_for_insert_chunks_small_rows_by_row_count():
    rows = [(i, None, None, None, None, None, None) for i in range(5)]
    chunks = list(chunk_rows_for_insert(rows, "issue", max_rows=2))
    assert [len(chunk) for chunk in chunks] == [2, 2, 1]


def test_chunk_rows_for_insert_chunks_large_rows_by_size():
    big_payload = "x" * 300_000
    rows = [(i, None, None, big_payload, None, None, None) for i in range(5)]

    chunks = list(chunk_rows_for_insert(rows, "stance", max_chars=500_000, max_rows=1000))

    assert len(chunks) > 1
    for chunk in chunks:
        assert sum(_row_param_chars(row) for row in chunk) <= 500_000


def test_chunk_rows_for_insert_reproduces_the_stance_regression():
    """200 rows at ~5,300 chars each is exactly what exceeded the server's 1,048,576-char
    combined parameter limit in a single INSERT.
    """
    payload = "x" * 5300
    rows = [
        (i, "node", i, payload, "2026-08-01 00:00:00.000000", "2026-08-25T00:00:00", "run-1")
        for i in range(200)
    ]

    chunks = list(chunk_rows_for_insert(rows, "stance"))

    assert len(chunks) > 1
    for chunk in chunks:
        assert sum(_row_param_chars(row) for row in chunk) <= MAX_INSERT_PARAM_CHARS


def test_chunk_rows_for_insert_preserves_row_order_across_the_split():
    payload = "x" * 5300
    rows = [
        (i, "node", i, payload, "2026-08-01 00:00:00.000000", "2026-08-25T00:00:00", "run-1")
        for i in range(200)
    ]

    chunks = list(chunk_rows_for_insert(rows, "stance"))

    flattened = [row[0] for chunk in chunks for row in chunk]
    assert flattened == list(range(200))


def test_chunk_rows_for_insert_flushes_around_an_oversized_row_and_keeps_order(caplog):
    """A row bigger than the whole budget can't be split: it goes out alone, loudly, and
    the rows around it still land in order rather than being folded into its statement.
    """
    huge_payload = "x" * (MAX_INSERT_PARAM_CHARS + 1)
    rows = [
        (1, None, None, "small", None, None, None),
        (2, None, None, huge_payload, None, None, None),
        (3, None, None, "small", None, None, None),
    ]

    with caplog.at_level("WARNING"):
        chunks = list(chunk_rows_for_insert(rows, "stance"))

    assert chunks == [[rows[0]], [rows[1]], [rows[2]]]
    assert any("stance" in record.message for record in caplog.records)


def test_insert_rows_splits_a_stance_sized_batch_into_multiple_statements():
    """Regression test for the reported failure at the insert_rows level: the combined
    bound-parameter size of any one statement must stay under the server's limit.
    """
    payload = "x" * 5300
    rows = [
        (i, "node", i, payload, "2026-08-01 00:00:00.000000", "2026-08-25T00:00:00", "run-1")
        for i in range(200)
    ]
    connection = FakeConnection([])

    insert_rows(connection, "cat", "sch", "stance", rows)

    executed = connection.cursor().executed
    assert len(executed) > 1
    for _, parameters in executed:
        total = sum(0 if v is None else len(str(v)) for v in parameters.values())
        assert total <= MAX_INSERT_PARAM_CHARS


def _ddl_column_names(sql: str) -> list[str]:
    """Column names declared in a `CREATE TABLE (...)` statement, in order."""
    inside = sql[sql.index("(") + 1 : sql.rindex(")")]
    return [part.strip().split()[0] for part in inside.split(",")]


def _insert_column_names(sql: str) -> list[str]:
    """Column names an `INSERT INTO t (...) VALUES ...` statement targets, in order."""
    start = sql.index("(", sql.index("INSERT INTO")) + 1
    end = sql.index(")", start)
    return [part.strip() for part in sql[start:end].split(",")]


def test_landing_table_declares_exactly_the_row_builder_columns_plus_loaded_at():
    """A renamed DDL column would otherwise land its row-builder counterpart as a silent NULL."""
    connection = FakeConnection([])
    create_landing_table(connection, "cat", "sch", "stance")
    ddl_columns = _ddl_column_names(connection.cursor().executed[-1][0])

    assert set(ddl_columns) == {*INSERT_COLUMNS, "loaded_at"}


def test_insert_rows_column_list_matches_the_landing_table_column_order():
    """The INSERT's column list must match the DDL's positions so a bound param lands right."""
    ddl_connection = FakeConnection([])
    create_landing_table(ddl_connection, "cat", "sch", "stance")
    ddl_columns = _ddl_column_names(ddl_connection.cursor().executed[-1][0])

    insert_connection = FakeConnection([])
    insert_rows(insert_connection, "cat", "sch", "stance", [_INSERT_ROW])
    insert_columns = _insert_column_names(insert_connection.cursor().executed[-1][0])

    assert insert_columns == ddl_columns


def _config(**overrides):
    base = dict(
        catalog="cat",
        dbt_schema="dbt",
        source_schema="src",
        api_token="tok",
        max_workers=2,
        requests_per_second=1000.0,
        full_reload=False,
        dag_run_id="run-1",
        extracted_at="2026-08-25T00:00:00",
    )
    base.update(overrides)
    return ExtractConfig(**base)


def _worklist(pairs):
    """Convert a list of (id, changed_at) pairs into the parallel-array shape read_worklist
    returns -- an actual array("q"), not a list -- so extract_entity tests exercise the real
    type through slicing, ids[-1], and batched() instead of only the dedicated read_worklist
    test doing so.
    """
    if not pairs:
        return array("q"), []
    ids, changed_at = zip(*pairs, strict=True)
    return array("q", ids), list(changed_at)


def test_read_worklist_drains_the_cursor_in_chunks_rather_than_all_at_once():
    """fetchall() on a large worklist is what OOM-killed a prod task; the reader must
    release the connector's row objects incrementally."""
    calls = []

    class ChunkedCursor:
        def __init__(self):
            self.rows = [(i, datetime(2026, 8, 1, 9, 0, 0)) for i in range(1, 5001)]
            self.pos = 0

        def execute(self, sql, parameters=None):
            pass

        def fetchmany(self, size):
            calls.append(size)
            chunk = self.rows[self.pos : self.pos + size]
            self.pos += len(chunk)
            return chunk

        def fetchall(self):
            raise AssertionError("read_worklist must not call fetchall()")

        def close(self):
            pass

    class Conn:
        def __init__(self):
            self.cur = ChunkedCursor()

        def cursor(self, *a, **k):
            return self.cur

    ids, changed_at = read_worklist(Conn(), ENTITY_SPECS["geofence"], _config(), (None, None))

    assert len(ids) == 5000
    assert len(changed_at) == 5000
    assert ids[0] == 1 and ids[-1] == 5000
    assert len(calls) > 1, "the cursor was drained in one call, not in chunks"


@pytest.mark.parametrize("entity", ["candidacy", "party", "person"])
def test_read_worklist_hands_each_builder_that_entitys_own_landing_table(entity):
    """party, stance and endorsement share candidacy's builder but land in their own tables, so the
    never-landed check has to be keyed on the calling entity, which only read_worklist knows.
    """
    seen = {}

    def recording_builder(
        catalog,
        dbt_schema,
        *,
        source_schema=None,
        after_changed_at=None,
        after_source_id=None,
        own_landing_table=None,
    ):
        seen["own_landing_table"] = own_landing_table
        return "SELECT 1"

    class EmptyCursor:
        def execute(self, sql, parameters=None):
            pass

        def fetchmany(self, size):
            return []

        def close(self):
            pass

    class Conn:
        def cursor(self, *a, **k):
            return EmptyCursor()

    spec = EntitySpec(entity, "Candidacy", CANDIDACY_SELECTION, 100, recording_builder)
    read_worklist(Conn(), spec, _config(), (None, None))

    assert seen["own_landing_table"] == f"`cat`.`src`.`ballotready_{entity}_raw`"


@pytest.mark.parametrize(
    "field,value", [("catalog", "cat; drop table x"), ("source_schema", "src; drop table x")]
)
def test_read_worklist_rejects_an_injected_identifier_before_rendering_the_landing_table(field, value):
    """The landing table name reaches the builder pre-rendered, so it is validated where it is
    built rather than relying on the DDL call that happens to run first in extract_entity.
    """
    spec = EntitySpec("candidacy", "Candidacy", CANDIDACY_SELECTION, 100, lambda *a, **k: "SELECT 1")
    with pytest.raises(ValueError, match=field):
        # The connection is never reached: validation must fail before any SQL is rendered.
        read_worklist(None, spec, _config(**{field: value}), (None, None))


def test_extract_entity_returns_early_when_the_worklist_is_empty(monkeypatch):
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: ([], [])
    )
    inserted = MagicMock()
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", inserted)

    summary = extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config())

    assert summary["ids_requested"] == 0
    assert summary["rows_written"] == 0
    assert summary["windows"] == 0
    assert summary["cursor_source_changed_at"] is None
    inserted.assert_not_called()


def test_extract_entity_counts_unresolved_ids_in_the_summary(monkeypatch):
    """Ids the API returned nothing for land as NULL payloads; the count is otherwise only
    discoverable by querying the landing table."""
    worklist = _worklist([(i, datetime(2026, 8, 1, 9, 0, 0)) for i in (1, 2, 3)])
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: worklist
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.fetch_nodes",
        lambda batch, *a, **k: [
            FetchedNode(i, None if i == 2 else {"databaseId": i, "id": "x"}) for i in batch
        ],
    )
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", MagicMock())

    summary = extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config())

    assert summary["rows_written"] == 3
    assert summary["unresolved"] == 1
    assert summary["bisects"] == 0


def test_extract_entity_formats_the_cursor_timestamp_when_the_worklist_is_empty(monkeypatch):
    cursor_ts = datetime(2026, 8, 1, 9, 0, 0)
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_cursor", lambda *a, **k: (cursor_ts, 5)
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: ([], [])
    )

    summary = extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config())

    assert summary["cursor_source_changed_at"] == "2026-08-01 09:00:00.000000"


def test_extract_entity_writes_one_insert_per_window_and_the_right_number_of_windows(monkeypatch):
    total_ids = WINDOW_SIZE * 2 + 50
    worklist = _worklist([(i, datetime(2026, 8, 1)) for i in range(1, total_ids + 1)])
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: worklist
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.fetch_nodes",
        lambda batch, *a, **k: [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch],
    )
    inserted_calls = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, catalog, schema, entity, rows: inserted_calls.append(rows),
    )

    summary = extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config())

    expected_windows = -(-total_ids // WINDOW_SIZE)  # ceil division
    assert len(inserted_calls) == expected_windows
    assert summary["windows"] == expected_windows
    assert summary["rows_written"] == total_ids
    assert sum(len(rows) for rows in inserted_calls) == total_ids
    assert len(inserted_calls[0]) == WINDOW_SIZE
    assert len(inserted_calls[-1]) == total_ids - WINDOW_SIZE * (expected_windows - 1)


def test_extract_entity_inserts_a_windows_rows_in_source_changed_at_requested_id_order(monkeypatch):
    """The correctness property the windowed insert depends on: rows within a window must land
    sorted by (source_changed_at, requested_id), not in whatever order threads happened to finish.
    """
    base = datetime(2026, 8, 1)
    # changed_at decreases as id increases, so a correct sort reverses id order -- this would pass
    # by accident if it merely preserved fetch/submission order instead of actually sorting.
    worklist = _worklist([(i, base + timedelta(seconds=250 - i)) for i in range(1, 251)])
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: worklist
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.fetch_nodes",
        lambda batch, *a, **k: [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch],
    )
    inserted_calls = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, catalog, schema, entity, rows: inserted_calls.append(rows),
    )

    extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config())

    assert len(inserted_calls) == 1
    assert [row[0] for row in inserted_calls[0]] == list(range(250, 0, -1))


def test_extract_entity_skips_the_cursor_on_full_reload(monkeypatch):
    seen = {}
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_cursor",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("cursor must not be read")),
    )

    def _fake_read_worklist(conn, spec, config, after):
        # `after` is (None, None), a truthy tuple, so `... or []` would never
        # fall through; record it and return the empty worklist explicitly.
        seen["after"] = after
        return [], []

    monkeypatch.setattr("include.custom_functions.ballotready_graphql.read_worklist", _fake_read_worklist)

    extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config(full_reload=True))

    assert seen["after"] == (None, None)


def test_extract_entity_aborts_before_the_failing_windows_insert(monkeypatch):
    """A worker failure must abort before that window's INSERT; earlier committed windows stay
    committed, or the cursor would skip the failed window's ids forever.
    """
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.WINDOW_SIZE", 100)
    worklist = _worklist([(i, datetime(2026, 8, 1)) for i in range(1, 301)])  # three windows of 100
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: worklist
    )

    def flaky_fetch(batch, *a, **k):
        if batch[0] == 201:
            raise RuntimeError("boom")
        return [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch]

    monkeypatch.setattr("include.custom_functions.ballotready_graphql.fetch_nodes", flaky_fetch)
    inserted_calls = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, catalog, schema, entity, rows: inserted_calls.append(rows),
    )

    with pytest.raises(RuntimeError, match="boom"):
        extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config())

    assert len(inserted_calls) == 2  # the two windows before the failing one committed
    assert [row[0] for row in inserted_calls[0]] == list(range(1, 101))
    assert [row[0] for row in inserted_calls[1]] == list(range(101, 201))


_ALL_LANDING_TABLES = {name: landing_table("cat", "src", name) for name in ENTITY_SPECS}


class _SchemaAwareCursor:
    """Tracks which landing tables CREATE TABLE has touched and raises on a SELECT against
    any landing table that has not been created, the way Databricks raises
    TABLE_OR_VIEW_NOT_FOUND. Lets a test reproduce the original bug (a table read by one
    entity's worklist but never created because the entity that owns it did not run).
    """

    def __init__(self, known_tables: set[str]):
        self._known = known_tables
        self._result: list[tuple] = []

    def execute(self, sql, parameters=None):
        if sql.startswith("CREATE TABLE IF NOT EXISTS"):
            self._known.update(t for t in _ALL_LANDING_TABLES.values() if t in sql)
            self._result = []
            return
        if sql.startswith("CREATE SCHEMA"):
            self._result = []
            return
        referenced = {t for t in _ALL_LANDING_TABLES.values() if t in sql}
        missing = referenced - self._known
        if missing:
            raise RuntimeError(f"TABLE_OR_VIEW_NOT_FOUND: {sorted(missing)}")
        self._result = []

    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return self._result

    def fetchmany(self, size):
        # This fake's _result is always empty by the time read_worklist runs, so one call
        # draining it to [] is enough to end the loop -- no chunking behavior to fake here.
        result, self._result = self._result, []
        return result

    def close(self):
        pass


class _SchemaAwareConnection:
    def __init__(self, known_tables: set[str] | None = None):
        self.known_tables: set[str] = known_tables if known_tables is not None else set()

    def cursor(self, *args, **kwargs):
        return _SchemaAwareCursor(self.known_tables)


def test_extract_entity_for_issue_creates_its_own_table_and_the_stance_table(monkeypatch):
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: ([], [])
    )
    connection = _SchemaAwareConnection()

    extract_entity(ENTITY_SPECS["issue"], connection, _config())

    assert connection.known_tables == {
        _ALL_LANDING_TABLES["issue"],
        _ALL_LANDING_TABLES["stance"],
    }


def test_extract_entity_with_no_reads_tables_creates_only_its_own_table(monkeypatch):
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: ([], [])
    )
    connection = _SchemaAwareConnection()

    extract_entity(ENTITY_SPECS["filing_period"], connection, _config())

    assert connection.known_tables == {_ALL_LANDING_TABLES["filing_period"]}


def test_extract_entity_for_issue_against_an_existing_empty_stance_table_does_not_raise():
    """The regression this guards: with entities=["issue"], stance's task never runs. If
    extract_entity did not also create stance's table, issue_worklist_sql's anti-join against
    it would raise TABLE_OR_VIEW_NOT_FOUND instead of reaching the empty-worklist return.
    """
    connection = _SchemaAwareConnection(known_tables={_ALL_LANDING_TABLES["stance"]})

    summary = extract_entity(ENTITY_SPECS["issue"], connection, _config())

    assert summary["ids_requested"] == 0
    assert summary["rows_written"] == 0
    assert summary["windows"] == 0


class _LandingCursor:
    """A cursor whose execute() understands the three statements extract_entity issues -- DDL
    (no-op), the max-cursor SELECT, and a multi-row INSERT -- against a shared in-memory table.
    Lets read_cursor and insert_rows run for real, rather than mocking the property under test.
    """

    def __init__(self, rows: list[tuple[int, datetime]]):
        self._rows = rows
        self._result: list[tuple] = []

    def execute(self, sql, parameters=None):
        if sql.startswith(("CREATE SCHEMA", "CREATE TABLE")):
            self._result = []
        elif sql.startswith("SELECT source_changed_at, requested_id FROM"):
            if self._rows:
                requested_id, changed_at = max(self._rows, key=lambda r: (r[1], r[0]))
                self._result = [(changed_at, requested_id)]
            else:
                self._result = []
        elif sql.startswith("INSERT INTO"):
            parameters = parameters or {}
            i = 0
            while f"requested_id_{i}" in parameters:
                self._rows.append(
                    (
                        parameters[f"requested_id_{i}"],
                        datetime.fromisoformat(parameters[f"source_changed_at_{i}"]),
                    )
                )
                i += 1
            self._result = []
        else:
            raise AssertionError(f"unexpected SQL in this fake: {sql}")

    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return self._result

    def close(self):
        pass


class _LandingConnection:
    """An in-memory landing table, shared across two extract_entity calls (a run, then its retry)."""

    def __init__(self):
        self.rows: list[tuple[int, datetime]] = []

    def cursor(self, *args, **kwargs):
        return _LandingCursor(self.rows)


def _fake_read_worklist_over(full_worklist):
    """A worklist builder that applies the real keyset filter in Python, so the retry in the test
    below reads a worklist that actually reflects the cursor read_cursor already reported.
    """

    def _read(conn, spec, config, after):
        after_changed_at, after_source_id = after
        if after_changed_at is None:
            return _worklist(list(full_worklist))
        return _worklist(
            [
                (source_id, changed_at)
                for source_id, changed_at in full_worklist
                if (changed_at, source_id) > (after_changed_at, after_source_id)
            ]
        )

    return _read


def test_committed_windows_form_a_cursor_prefix_so_a_retry_resumes_after_them(monkeypatch):
    """A crash mid-run must not skip or duplicate ids: earlier windows are already committed, and
    the retry's cursor read must resume exactly where the crash left off.
    """
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.WINDOW_SIZE", 2)
    base = datetime(2026, 8, 1)
    full_worklist = [(i, base + timedelta(seconds=i)) for i in range(1, 6)]  # 5 ids, ascending
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist",
        _fake_read_worklist_over(full_worklist),
    )

    attempted = []

    def flaky_fetch(batch, *a, **k):
        attempted.extend(batch)
        if list(batch) == [3, 4] and attempted.count(3) == 1:
            raise RuntimeError("boom")
        return [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch]

    monkeypatch.setattr("include.custom_functions.ballotready_graphql.fetch_nodes", flaky_fetch)

    connection = _LandingConnection()
    config = _config()

    with pytest.raises(RuntimeError, match="boom"):
        extract_entity(ENTITY_SPECS["issue"], connection, config)

    # Window 1 ([1, 2]) landed; window 2 ([3, 4]) never did.
    assert sorted(row[0] for row in connection.rows) == [1, 2]

    extract_entity(ENTITY_SPECS["issue"], connection, config)

    landed_ids = [row[0] for row in connection.rows]
    assert sorted(landed_ids) == [1, 2, 3, 4, 5]
    assert len(landed_ids) == len(set(landed_ids))  # no duplicates: the retry did not redo window 1


def test_extract_entity_lands_a_straggler_below_the_cursor_without_moving_it(monkeypatch):
    """A worklist row the unseen branch contributed carries its own old timestamp. It must land,
    and it must not become the cursor, or a later keyed page would start behind rows already seen.
    The timestamps mirror the production incident: cursor 08-31, straggler 08-29, fresh row 09-14.
    """
    cursor_ts = datetime(2026, 8, 31, 6, 44, 6)
    straggler_ts = datetime(2026, 8, 29, 3, 39, 25)
    fresh_ts = datetime(2026, 9, 14, 7, 0, 46)
    connection = _LandingConnection()
    connection.rows.append((1122681, cursor_ts))  # what read_cursor reports before the run
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist",
        lambda *a, **k: _worklist([(1239731, straggler_ts), (1251683, fresh_ts)]),
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.fetch_nodes",
        lambda batch, *a, **k: [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch],
    )

    summary = extract_entity(ENTITY_SPECS["candidacy"], connection, _config())

    landed = dict(connection.rows)
    assert landed[1239731] == straggler_ts
    assert landed[1251683] == fresh_ts
    assert summary["stragglers"] == 1
    assert summary["cursor_source_changed_at"] == format_cursor_ts(fresh_ts)
    assert read_cursor(connection, "cat", "src", "candidacy") == (fresh_ts, 1251683)


def test_extract_entity_summary_keeps_the_prior_cursor_when_only_stragglers_ran(monkeypatch):
    """A straggler-only worklist, which is what the first run after a late snapshot looks like,
    lands nothing above the cursor. The summary must then report the cursor unchanged, as the
    landing table itself will on the next read, not the last straggler's old stamp.
    """
    cursor_ts = datetime(2026, 8, 31, 6, 44, 6)
    connection = _LandingConnection()
    connection.rows.append((1122681, cursor_ts))
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist",
        lambda *a, **k: _worklist(
            [(1239731, datetime(2026, 8, 29, 3, 39, 25)), (1239732, datetime(2026, 8, 29, 3, 40, 0))]
        ),
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.fetch_nodes",
        lambda batch, *a, **k: [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch],
    )

    summary = extract_entity(ENTITY_SPECS["candidacy"], connection, _config())

    assert summary["stragglers"] == 2
    assert summary["rows_written"] == 2
    assert summary["cursor_source_changed_at"] == format_cursor_ts(cursor_ts)
    assert summary["cursor_requested_id"] == 1122681
    assert read_cursor(connection, "cat", "src", "candidacy") == (cursor_ts, 1122681)


def test_extract_entity_reports_zero_stragglers_when_there_is_no_cursor(monkeypatch):
    """On a full sweep nothing is behind a cursor, so the count must not mistake old rows for it."""
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist",
        lambda *a, **k: _worklist([(1, datetime(2026, 8, 1)), (2, datetime(2026, 8, 2))]),
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.fetch_nodes",
        lambda batch, *a, **k: [FetchedNode(i, {"databaseId": i, "id": "x"}) for i in batch],
    )
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", MagicMock())

    summary = extract_entity(ENTITY_SPECS["issue"], FakeConnection([]), _config(full_reload=True))

    assert summary["stragglers"] == 0


def test_make_session_pool_covers_every_worker():
    """Below max_workers in the pool, extra threads queue on the pool and gain nothing."""
    session = make_session(8)
    adapter = session.get_adapter("https://bpi.civicengine.com/graphql")
    assert adapter._pool_connections >= 8
    assert adapter._pool_maxsize >= 8


# airflow_source tables landed by some other DAG, listed one by one rather than tolerated: the
# assertion below is an equality, so a table added there without a decision here fails instead of
# quietly widening what the extractor is expected to have produced.
NON_BALLOTREADY_AIRFLOW_TABLES = {"bifrost_request_log"}


def test_dbt_declares_a_source_for_every_registered_entity():
    """The registry names the landing tables; dbt's sources must list exactly those.

    A tenth entity added here lands a table dbt has no source for, so nothing declares its
    freshness and no staging model can `source()` it. Nothing fails at the time, which is why
    this asserts across the subproject boundary rather than trusting the two lists to agree.
    """
    sources_yaml = Path(__file__).resolve().parents[3] / "dbt/project/models/staging/__sources.yaml"
    assert sources_yaml.is_file(), f"dbt sources file not found at {sources_yaml}"

    sources = yaml.safe_load(sources_yaml.read_text())["sources"]
    airflow_source = next(s for s in sources if s["name"] == "airflow_source")
    declared = {table["name"] for table in airflow_source["tables"]}

    assert (
        declared == {f"ballotready_{entity}_raw" for entity in ENTITY_SPECS} | NON_BALLOTREADY_AIRFLOW_TABLES
    )


def _measure(i):
    return {"id": f"gid-{i}", "databaseId": i, "updatedAt": "2026-09-01T12:00:00Z", "name": f"Measure {i}"}


def _measures_page(nodes, has_next, end_cursor):
    page_info = {"hasNextPage": has_next, "endCursor": end_cursor}
    return {"data": {"measures": {"nodes": nodes, "pageInfo": page_info}}}


def _partial_page(nodes, has_next, end_cursor):
    """GraphQL partial result: a nulled node plus the null-propagation error that explains it."""
    body = _measures_page(nodes, has_next, end_cursor)
    body["errors"] = [{"message": "Cannot return null for non-nullable field Measure.state"}]
    return body


def test_fetch_list_pages_to_the_end_and_refuses_a_stuck_cursor():
    session = FakeSession(
        [
            FakeResponse(body=_partial_page([_measure(1), None, _measure(2)], True, "c1")),
            FakeResponse(body=_measures_page([_measure(3)], False, "c2")),
        ]
    )
    floor = {"electionDay": {"gte": "2026-09-18"}}

    pages = list(fetch_list("measures", "Measure", MEASURE_SELECTION, floor, "tok", _limiter(), session))

    assert [[n["databaseId"] for n in nodes] for nodes, _ in pages] == [[1, 2], [3]]
    assert [nulls for _, nulls in pages] == [1, 0]
    assert [v["after"] for v in session.variables] == [None, "c1"]
    assert session.variables[0]["first"] == 100
    assert session.variables[0]["filterBy"] == floor

    # hasNextPage with a null or already-seen cursor would refetch pages forever, and
    # max_active_runs=1 would then hold every later schedule behind it.
    stuck = FakeSession([FakeResponse(body=_measures_page([_measure(1)], True, None))])
    cycling = FakeSession(
        [
            FakeResponse(body=_measures_page([_measure(1)], True, "a")),
            FakeResponse(body=_measures_page([_measure(2)], True, "b")),
            FakeResponse(body=_measures_page([_measure(3)], True, "a")),
        ]
    )
    for session in (stuck, cycling):
        with pytest.raises(RuntimeError, match="without a new endCursor"):
            list(fetch_list("measures", "Measure", MEASURE_SELECTION, None, "tok", _limiter(), session))


@pytest.mark.parametrize(
    "body,match",
    [
        # errors with no data at all
        ({"errors": [{"message": "total failure"}]}, "CivicEngine GraphQL errors"),
        # an error that is not GraphQL null-propagation, even alongside data
        (
            {
                **_measures_page([_measure(1)], False, None),
                "errors": [{"message": "Query complexity exceeded"}],
            },
            "GraphQL errors on measures",
        ),
        # a page whose pageInfo was nulled: reading on would silently truncate the listing
        ({"data": {"measures": {"nodes": [_measure(1)], "pageInfo": None}}}, "unusable measures page"),
    ],
)
def test_fetch_list_fails_closed_on_anything_but_a_nulled_node(body, match):
    session = FakeSession([FakeResponse(body=body)])
    with pytest.raises(RuntimeError, match=match):
        list(fetch_list("measures", "Measure", MEASURE_SELECTION, None, "tok", _limiter(), session))


def test_extract_entity_lists_measures_and_lands_every_non_null_node(monkeypatch):
    pages = iter(
        [
            _measures_page([_measure(1), None, _measure(2)], True, "c1"),
            _measures_page([_measure(3)], False, "c2"),
        ]
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql._post_graphql", lambda *a, **k: next(pages)
    )
    inserted = MagicMock()
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", inserted)

    summary = extract_entity(ENTITY_SPECS["measure"], FakeConnection([]), _config())

    rows = inserted.call_args_list[0].args[4]
    assert [(r.requested_id, r.database_id, r.node_id) for r in rows] == [
        (1, 1, "gid-1"),
        (2, 2, "gid-2"),
        (3, 3, "gid-3"),
    ]
    assert rows[0].source_changed_at == "2026-09-01 12:00:00.000000"
    assert json.loads(rows[0].payload)["name"] == "Measure 1"
    assert summary == {
        "entity": "measure",
        "rows_written": 3,
        "null_nodes": 1,
        "filters": [{"electionDay": {"gte": "2026-08-25"}}],
    }


def test_measure_list_filter_floors_at_the_run_date_unless_full_reload():
    assert measure_list_filters(_config(extracted_at="2026-09-18T23:59:59+00:00"), None) == (
        {"electionDay": {"gte": "2026-09-18"}},
    )
    assert measure_list_filters(_config(full_reload=True), None) == (None,)


def test_fetch_list_omits_the_filter_argument_on_an_unfiltered_root():
    """`issues` and `mtfcc` take no filterBy, and declaring one fails the whole query."""
    session = FakeSession([FakeResponse(body=_measures_page([_measure(1)], False, None))])

    list(fetch_list("measures", "Measure", MEASURE_SELECTION, None, "tok", _limiter(), session))

    assert "filterBy" not in session.variables[0]
    assert "Filter" not in session.payloads[0]["query"]


def _micros(naive_utc: datetime) -> int:
    return int(naive_utc.replace(tzinfo=UTC).timestamp() * 1_000_000)


def test_updated_since_starts_at_the_airbyte_freeze_and_then_follows_the_landing_table():
    first = updated_since_list_filters(_config(), None)
    assert first == ({"updatedAt": {"gte": AIRBYTE_FREEZE_AT.isoformat() + "Z"}},)

    landed = datetime(2026, 12, 7, 12, 0, 0)
    later = updated_since_list_filters(_config(), landed)
    assert later == ({"updatedAt": {"gte": (landed - UPDATED_AT_OVERLAP).isoformat() + "Z"}},)

    assert updated_since_list_filters(_config(full_reload=True), landed) == (None,)


def test_race_filters_add_a_roster_window_around_the_run_date():
    """A candidacy added to a race does not bump the race's updatedAt, so near-term rosters are
    re-read every run whatever their updatedAt says."""
    changed, roster = race_list_filters(_config(extracted_at="2026-12-08T00:00:00+00:00"), None)

    assert changed == {"updatedAt": {"gte": AIRBYTE_FREEZE_AT.isoformat() + "Z"}}
    assert roster == {"electionDay": {"gte": "2026-11-08", "lte": "2027-08-05"}}
    assert race_list_filters(_config(full_reload=True), None) == (None,)


def test_extract_list_runs_one_pass_per_filter_and_lands_both(monkeypatch):
    bodies = iter(
        [
            {"data": {"races": {"nodes": [_measure(1)], "pageInfo": {"hasNextPage": False}}}},
            {"data": {"races": {"nodes": [_measure(1), _measure(2)], "pageInfo": {"hasNextPage": False}}}},
        ]
    )
    sent = []

    def post(payload, *a, **k):
        sent.append(payload["variables"].get("filterBy"))
        return next(bodies)

    monkeypatch.setattr("include.custom_functions.ballotready_graphql._post_graphql", post)
    inserted = MagicMock()
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", inserted)

    summary = extract_entity(ENTITY_SPECS["race"], FakeConnection([]), _config())

    assert [f and next(iter(f)) for f in sent] == ["updatedAt", "electionDay"]
    # A race both passes list lands once per buffer, as the later fetch.
    assert [r.requested_id for r in inserted.call_args_list[0].args[4]] == [1, 2]
    assert summary["rows_written"] == 2


def test_extract_list_floors_at_the_last_completed_run(monkeypatch):
    landed = datetime(2026, 12, 7, 12, 0, 0)
    sent = []

    def post(payload, *a, **k):
        sent.append(payload["variables"]["filterBy"])
        return {"data": {"positions": {"nodes": [], "pageInfo": {"hasNextPage": False}}}}

    monkeypatch.setattr("include.custom_functions.ballotready_graphql._post_graphql", post)
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", MagicMock())

    extract_entity(ENTITY_SPECS["position"], FakeConnection([(_micros(landed),)]), _config())

    assert sent == [{"updatedAt": {"gte": (landed - UPDATED_AT_OVERLAP).isoformat() + "Z"}}]


@pytest.mark.parametrize(
    "last_extracted,full_reload,expect_skip",
    [
        (datetime(2026, 12, 5), False, True),
        (datetime(2026, 11, 30), False, False),
        # A week to the day, started a few seconds later than this run: due, not a day late.
        (datetime(2026, 12, 1, 0, 0, 5), False, False),
        (datetime(2026, 12, 1, 12, 0, 1), False, True),
        (None, False, False),
        (datetime(2026, 12, 5), True, False),
    ],
)
def test_weekly_entities_skip_until_a_week_has_passed(monkeypatch, last_extracted, full_reload, expect_skip):
    calls = []

    def post(payload, *a, **k):
        calls.append(payload)
        return {"data": {"places": {"nodes": [_measure(1)], "pageInfo": {"hasNextPage": False}}}}

    monkeypatch.setattr("include.custom_functions.ballotready_graphql._post_graphql", post)
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", MagicMock())
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_last_complete_size", lambda *a: None
    )
    rows = [(_micros(last_extracted),)] if last_extracted else []

    summary = extract_entity(
        ENTITY_SPECS["place"],
        FakeConnection(rows),
        _config(extracted_at="2026-12-08T00:00:00+00:00", full_reload=full_reload),
    )

    assert summary.get("skipped_until_due", False) is expect_skip
    assert (len(calls) == 0) is expect_skip
    # Unfiltered roots never send a filterBy.
    assert all("filterBy" not in c["variables"] for c in calls)


def test_race_keeps_the_certified_roster_and_adds_the_uncertified_one_beside_it():
    """Downstream reads `candidacies` as certified-only, as Airbyte landed it; the uncertified
    roster is an alias so that reading does not change underneath it."""
    assert "candidacies { databaseId id }" in RACE_SELECTION
    assert "candidaciesIncludingUncertified: candidacies(includeUncertified: true)" in RACE_SELECTION


def test_a_list_run_marks_completion_only_after_every_pass_pages_to_the_end(monkeypatch):
    """The floor is the last completed run's start, never max(source_changed_at): pages are not in
    updatedAt order and windows flush as they page, so a run that dies part way can have landed a
    row changed later than rows it never reached. A retry must list the same window again."""
    inserted = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, cat, sch, ent, rows: inserted.append(list(rows)),
    )
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.WINDOW_SIZE", 1)
    recent = {**_measure(1), "updatedAt": "2026-12-07T23:00:00Z"}
    bodies = iter(
        [
            {
                "data": {
                    "positions": {"nodes": [recent], "pageInfo": {"hasNextPage": True, "endCursor": "c1"}}
                }
            },
            RuntimeError("429 retries exhausted"),
        ]
    )

    def post(payload, *a, **k):
        body = next(bodies)
        if isinstance(body, Exception):
            raise body
        return body

    monkeypatch.setattr("include.custom_functions.ballotready_graphql._post_graphql", post)

    with pytest.raises(RuntimeError, match="429"):
        extract_entity(ENTITY_SPECS["position"], FakeConnection([]), _config())

    # The recent row flushed, but no completion marker followed it.
    assert [r.requested_id for batch in inserted for r in batch] == [1]

    # The retry still finds no completed run, so it lists from the same floor, not from the
    # recent row's updatedAt.
    sent = []

    def post_ok(payload, *a, **k):
        sent.append(payload["variables"]["filterBy"])
        return {"data": {"positions": {"nodes": [], "pageInfo": {"hasNextPage": False}}}}

    monkeypatch.setattr("include.custom_functions.ballotready_graphql._post_graphql", post_ok)
    inserted.clear()
    extract_entity(ENTITY_SPECS["position"], FakeConnection([]), _config())

    assert sent == [{"updatedAt": {"gte": AIRBYTE_FREEZE_AT.isoformat() + "Z"}}]
    marker = inserted[-1][0]
    assert (marker.requested_id, marker.payload, marker.extracted_at) == (0, None, _config().extracted_at)


def test_the_completed_run_query_reads_only_the_marker_row():
    connection = FakeConnection([])
    read_last_completed(connection, "cat", "src", "election")
    sql = connection._cursor.executed[-1][0]
    assert "requested_id = 0 AND payload IS NULL" in sql
    assert "unix_micros(" in sql


def test_the_completed_run_is_read_as_utc_epoch_micros():
    """The warehouse returns epoch micros, so the session timezone cannot move the floor."""
    micros = 1796688000_000000  # 2026-12-08T00:00:00Z
    got = read_last_completed(FakeConnection([(micros,)]), "cat", "src", "election")
    assert got == datetime(2026, 12, 8, tzinfo=UTC)
    assert read_last_completed(FakeConnection([(None,)]), "cat", "src", "election") is None


def test_election_is_relisted_whole_because_race_count_moves_without_updated_at():
    """1,245 of 4,437 elections changed raceCount after the Airbyte freeze with the same updatedAt."""
    assert ENTITY_SPECS["election"].list_filters is None
    assert ENTITY_SPECS["election"].refresh_every is None


def test_a_node_two_passes_list_into_one_buffer_lands_once_as_the_later_fetch(monkeypatch):
    early = {**_measure(1), "updatedAt": "2026-12-01T00:00:00Z"}
    late = {**_measure(1), "updatedAt": "2026-12-07T00:00:00Z"}
    bodies = iter(
        [
            {"data": {"races": {"nodes": [early], "pageInfo": {"hasNextPage": False}}}},
            {"data": {"races": {"nodes": [late, _measure(2)], "pageInfo": {"hasNextPage": False}}}},
        ]
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql._post_graphql", lambda *a, **k: next(bodies)
    )
    inserted = MagicMock()
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", inserted)

    extract_entity(ENTITY_SPECS["race"], FakeConnection([]), _config())

    rows = inserted.call_args_list[0].args[4]
    assert [(r.requested_id, r.source_changed_at) for r in rows] == [
        (1, "2026-12-07 00:00:00.000000"),
        (2, "2026-09-01 12:00:00.000000"),
    ]


@pytest.mark.parametrize(
    "previous,listed,completes",
    [(None, 1, True), (100, 95, True), (100, 90, True), (100, 89, False), (100, 0, False)],
)
def test_a_whole_listing_that_shrinks_sharply_is_not_marked_complete(
    monkeypatch, previous, listed, completes
):
    """Staging reads only the latest complete listing of place and mtfcc, so an empty or truncated
    listing that completed would wipe them for every downstream model."""
    nodes = [_measure(i) for i in range(1, listed + 1)]
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql._post_graphql",
        lambda *a, **k: {"data": {"places": {"nodes": nodes, "pageInfo": {"hasNextPage": False}}}},
    )
    inserted = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, cat, sch, ent, rows: inserted.append(list(rows)),
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_last_complete_size", lambda *a: previous
    )

    if completes:
        extract_entity(ENTITY_SPECS["place"], FakeConnection([]), _config(full_reload=True))
        assert inserted[-1][0].requested_id == 0
    else:
        with pytest.raises(RuntimeError, match="refusing to mark it complete"):
            extract_entity(ENTITY_SPECS["place"], FakeConnection([]), _config(full_reload=True))
        assert all(r.requested_id != 0 for batch in inserted for r in batch)


def test_the_shrink_guard_covers_exactly_the_entities_staging_replaces_on_completion():
    """The dbt macro's whole_listed list and the guard must name the same entities."""
    import re

    macro = Path(__file__).resolve().parents[3] / "dbt/project/macros/ballotready_api_unioned.sql"
    listed = re.search(r"whole_listed = stream in \[([^\]]*)\]", macro.read_text()).group(1)
    in_macro = {name.strip().strip('"') for name in listed.split(",")}
    guarded = {name for name, spec in ENTITY_SPECS.items() if spec.replaces_on_complete}
    assert guarded == {"place", "mtfcc", "office_holder", "race_future"}
    # office_holder and race_future are not unioned with a frozen Airbyte table; their models
    # read the latest complete listing directly.
    assert in_macro == guarded - {"office_holder", "race_future"}
    assert LISTING_SHRINK_FLOOR == 0.9


def test_the_last_complete_size_counts_only_that_listings_data_rows():
    connection = FakeConnection([(73470,)])
    assert read_last_complete_size(connection, "cat", "src", "place") == 73470
    sql = connection._cursor.executed[-1][0]
    assert "raw.extracted_at = last.at" in sql and "raw.payload IS NOT NULL" in sql
    assert read_last_complete_size(FakeConnection([]), "cat", "src", "place") is None


def test_candidacy_ids_come_from_landed_race_rosters_not_the_s3_feed():
    """The S3 file stops at the contract end; the rosters, certified and uncertified, replace it."""
    sql = candidacy_worklist_sql(
        "cat", "dbt", source_schema="src", after_changed_at=None, after_source_id=None
    )
    assert "ballotready_s3" not in sql
    assert "`cat`.`src`.`ballotready_race_raw`" in sql
    assert "'$.candidacies'" in sql and "'$.candidaciesIncludingUncertified'" in sql


def test_candidacy_worklist_refetches_current_candidacies_weekly():
    """BallotReady can move a candidacy to a new candidate without bumping its updatedAt; a weekly
    refetch of candidacies whose election has not passed is what catches it."""
    sql = candidacy_worklist_sql(
        "cat",
        "dbt",
        source_schema="src",
        own_landing_table="`cat`.`src`.`ballotready_party_raw`",
        after_changed_at=CURSOR_TS,
        after_source_id=99,
    )
    stale = sql[sql.index("stale AS (") :]
    assert f"INTERVAL {CANDIDACY_REFRESH_AFTER_DAYS} DAYS" in stale
    assert f"election_day >= current_date() - INTERVAL {CANDIDACY_RESULT_LOOKBACK_DAYS} DAYS" in stale
    # Aged by the calling entity's own landings, so party refetches what party last landed...
    assert "FROM `cat`.`src`.`ballotready_party_raw` own" in stale
    # ...but the election comes from candidacy's payload: party, stance and endorsement select none.
    assert "FROM `cat`.`src`.`ballotready_candidacy_raw` WHERE payload IS NOT NULL" in stale
    assert CANDIDACY_REFRESH_AFTER_DAYS == 7
    assert sql.rstrip().endswith("ORDER BY source_changed_at ASC, source_id ASC")


def test_the_stale_refetch_never_moves_the_cursor_or_ignores_empty_landings():
    """Stamped with the id's newest landed source time, not the run clock: a wall-clock stamp
    would land as the cursor and floor out race updates older than it. Aged over every landing,
    so a deleted candidacy is not refetched daily just to land another empty row."""
    sql = candidacy_worklist_sql(
        "cat", "dbt", source_schema="src", own_landing_table="`cat`.`src`.`ballotready_party_raw`"
    )
    stale = sql[sql.index("stale AS (") : sql.index(") SELECT source_id, source_changed_at FROM keyed")]
    assert "current_timestamp() AS source_changed_at" not in stale
    assert "max(own.source_changed_at) AS source_changed_at" in stale
    aged = stale[stale.index("FROM `cat`.`src`.`ballotready_party_raw` own") : stale.index("HAVING")]
    # The only payload filter is inside the candidacy subquery, never on the rows being aged.
    assert "own.payload" not in aged


@pytest.mark.parametrize("entity", ["candidacy", "party", "stance", "endorsement"])
def test_every_candidacy_keyed_entity_can_find_its_election(entity):
    """The refetch's election comes from candidacy's payload, which is the only one that selects it."""
    assert "election {" in CANDIDACY_SELECTION
    sql = ENTITY_SPECS[entity].worklist_sql(
        "cat", "dbt", source_schema="src", own_landing_table=landing_table("cat", "src", entity)
    )
    assert "`cat`.`src`.`ballotready_candidacy_raw`" in sql


def test_position_geofence_lists_everything_on_a_first_run():
    """No frozen table carries position geofences, so the Airbyte-freeze floor would leave every
    position untouched since the freeze out of the geofence worklist for good."""
    spec = ENTITY_SPECS["position_geofence"]
    assert spec.list_filters(_config(), None) == (None,)
    landed = datetime(2026, 12, 7, 12, 0, 0)
    assert spec.list_filters(_config(), landed) == (
        {"updatedAt": {"gte": (landed - UPDATED_AT_OVERLAP).isoformat() + "Z"}},
    )


def test_candidacy_and_geofence_worklists_require_source_schema():
    for builder in (candidacy_worklist_sql, geofence_worklist_sql):
        with pytest.raises(ValueError, match="source_schema is required"):
            builder("cat", "dbt", after_changed_at=None, after_source_id=None)


def test_geofence_ids_come_from_landed_position_geofences_not_the_s3_feed():
    sql = geofence_worklist_sql(
        "cat", "dbt", source_schema="src", after_changed_at=None, after_source_id=None
    )
    assert "ballotready_s3" not in sql
    assert "`cat`.`src`.`ballotready_position_geofence_raw`" in sql
    assert "'$.geofences.nodes'" in sql


def test_office_holder_is_a_weekly_whole_listing_with_the_shrink_guard():
    spec = ENTITY_SPECS["office_holder"]
    assert (spec.list_root, spec.list_filters) == ("officeHolders", None)
    assert spec.refresh_every == timedelta(days=7)
    assert spec.replaces_on_complete


def test_a_fetch_by_id_listing_lists_only_ids_then_fetches_the_selection_by_id(monkeypatch):
    """officeHolders' parties and urls make a list page about a second; listing ids alone and
    fetching the full selection through nodes() in parallel is what keeps the weekly pull short."""
    listed = []

    def post(payload, *a, **k):
        listed.append(payload["query"])
        nodes = [{"databaseId": i} for i in (1, 2, 3)]
        return {"data": {"officeHolders": {"nodes": nodes, "pageInfo": {"hasNextPage": False}}}}

    fetched = []

    def fake_fetch_nodes(ids, node_type, selection, *a, **k):
        fetched.append((list(ids), node_type, selection))
        return [
            FetchedNode(
                i, None if i == 2 else {"databaseId": i, "id": f"g{i}", "updatedAt": "2026-12-01T00:00:00Z"}
            )
            for i in ids
        ]

    monkeypatch.setattr("include.custom_functions.ballotready_graphql._post_graphql", post)
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.fetch_nodes", fake_fetch_nodes)
    inserted = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, cat, sch, ent, rows: inserted.append(list(rows)),
    )
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_last_complete_size", lambda *a: None
    )

    summary = extract_entity(ENTITY_SPECS["office_holder"], FakeConnection([]), _config())

    # The listing asks for ids only, never the slow fields.
    assert "parties" not in listed[0] and "urls" not in listed[0]
    assert fetched == [([1, 2, 3], "OfficeHolder", OFFICE_HOLDER_SELECTION)]
    # A term deleted between listing and fetch comes back null and is skipped, not landed empty.
    data_rows = [r for batch in inserted for r in batch if r.requested_id != 0]
    assert [r.requested_id for r in data_rows] == [1, 3]
    assert summary["null_nodes"] == 1
    assert inserted[-1][0].requested_id == 0


def test_only_office_holder_fetches_by_id():
    assert {name for name, spec in ENTITY_SPECS.items() if spec.fetch_by_id} == {"office_holder"}


def test_only_office_holder_sets_an_execution_timeout():
    assert {
        name: spec.execution_timeout for name, spec in ENTITY_SPECS.items() if spec.execution_timeout
    } == {"office_holder": timedelta(hours=4), "race_future": timedelta(hours=3)}


def test_fetch_nodes_tolerates_null_propagation_only_when_asked():
    """One office-holder term nulled for a missing non-null field must not fail the weekly fetch."""
    body = {
        "data": {"nodes": [{"databaseId": 1}, None]},
        "errors": [{"message": "Cannot return null for non-nullable field OfficeHolder.position"}],
    }
    strict = FakeSession([FakeResponse(body=body)])
    with pytest.raises(RuntimeError):
        fetch_nodes([1, 2], "OfficeHolder", SELECTION, "tok", _limiter(), strict)

    tolerant = FakeSession([FakeResponse(body=body)])
    got = fetch_nodes(
        [1, 2], "OfficeHolder", SELECTION, "tok", _limiter(), tolerant, allow_null_propagation=True
    )
    assert got == [FetchedNode(1, {"databaseId": 1}), FetchedNode(2, None)]

    other = {"data": {"nodes": [{"databaseId": 1}]}, "errors": [{"message": "Query complexity exceeded"}]}
    with pytest.raises(RuntimeError, match="complexity"):
        fetch_nodes(
            [1],
            "OfficeHolder",
            SELECTION,
            "tok",
            _limiter(),
            FakeSession([FakeResponse(body=other)]),
            allow_null_propagation=True,
        )


def test_the_fetch_by_id_path_asks_fetch_nodes_to_tolerate_null_propagation(monkeypatch):
    seen = {}

    def fake_fetch_nodes(ids, *a, **k):
        seen.update(k)
        return [FetchedNode(i, {"databaseId": i}) for i in ids]

    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql._post_graphql",
        lambda *a, **k: {
            "data": {"officeHolders": {"nodes": [{"databaseId": 1}], "pageInfo": {"hasNextPage": False}}}
        },
    )
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.fetch_nodes", fake_fetch_nodes)
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.insert_rows", MagicMock())
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_last_complete_size", lambda *a: None
    )

    extract_entity(ENTITY_SPECS["office_holder"], FakeConnection([]), _config())

    assert seen.get("allow_null_propagation") is True


@pytest.mark.parametrize("entity", ["party", "stance", "endorsement"])
def test_a_candidacy_keyed_entity_creates_every_table_its_worklist_reads(monkeypatch, entity):
    """The stale refetch reads candidacy's landing table; on a fresh schema or an entities-filtered
    run that skips candidacy, it would raise TABLE_OR_VIEW_NOT_FOUND unless created here."""
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.read_worklist", lambda *a, **k: ([], [])
    )
    connection = _SchemaAwareConnection()

    extract_entity(ENTITY_SPECS[entity], connection, _config())

    assert {_ALL_LANDING_TABLES[name] for name in (entity, "race", "candidacy")} <= connection.known_tables
    sql = candidacy_worklist_sql(
        "cat", "src", source_schema="src", own_landing_table=_ALL_LANDING_TABLES[entity]
    )
    for table in ("race", "candidacy"):
        assert _ALL_LANDING_TABLES[table] in sql


def test_the_refetch_covers_recent_elections_so_results_land():
    """A result lands after election day without moving updatedAt, so upcoming-only would miss it."""
    assert CANDIDACY_RESULT_LOOKBACK_DAYS == 120


def test_office_holder_carries_its_position_inline():
    """The positions query no longer returns some positions (126 on 170 terms when measured), so a
    term carries its own position name, state and tier rather than depending on that join."""
    position = OFFICE_HOLDER_SELECTION.split("position {", 1)[1]
    fields = {line.strip() for line in position.split("normalizedPosition {", 1)[0].splitlines()}
    fields |= {line.strip() for line in position.split("}", 1)[1].split("}", 1)[0].splitlines()}
    for field in ("name", "state", "tier", "level", "mtfcc", "geoId", "judicial", "seats"):
        assert field in fields, field
    # candidate_office derives from the normalized position, so it comes inline too.
    assert "normalizedPosition { databaseId name }" in position
    assert "subAreaName" in position and "subAreaValue" in position


def test_race_future_is_a_weekly_whole_listing_of_future_races_with_the_shrink_guard():
    """the race task never re-lists a race it is not told changed, so a future race
    BallotReady deletes or re-creates under another election lingers. A complete weekly listing
    of every future race is what lets staging flag it."""
    spec = ENTITY_SPECS["race_future"]
    assert (spec.list_root, spec.node_type) == ("races", "Race")
    assert spec.refresh_every == timedelta(days=7)
    assert spec.replaces_on_complete
    assert not spec.fetch_by_id
    assert "candidacies" not in spec.selection
    assert "election { electionDay }" in spec.selection
    assert race_future_list_filters(_config(extracted_at="2026-12-14T23:00:00+00:00"), None) == (
        {"electionDay": {"gte": "2026-12-14"}},
    )
    # full_reload changes nothing: the sweep is always every future race.
    assert race_future_list_filters(
        _config(full_reload=True, extracted_at="2026-12-14T00:00:00+00:00"), None
    ) == ({"electionDay": {"gte": "2026-12-14"}},)


def test_race_future_guard_compares_only_races_still_in_the_future(monkeypatch):
    """A listing of future races shrinks by design whenever an election day passes, and one
    November general is over 10% of them. The baseline must drop the races whose election has
    passed, or the guard would refuse every listing after a big election day for good."""
    seen = []

    def fake_size(connection, catalog, schema, entity, baseline_filter=None):
        seen.append(baseline_filter)
        return 100  # previous listing's races still in the future

    nodes = [
        {"databaseId": i, "id": f"r{i}", "election": {"electionDay": "2028-11-07"}} for i in range(1, 92)
    ]
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql._post_graphql",
        lambda *a, **k: {"data": {"races": {"nodes": nodes, "pageInfo": {"hasNextPage": False}}}},
    )
    inserted = []
    monkeypatch.setattr(
        "include.custom_functions.ballotready_graphql.insert_rows",
        lambda conn, cat, sch, ent, rows: inserted.append(list(rows)),
    )
    monkeypatch.setattr("include.custom_functions.ballotready_graphql.read_last_complete_size", fake_size)

    extract_entity(
        ENTITY_SPECS["race_future"], FakeConnection([]), _config(extracted_at="2026-11-10T00:00:00+00:00")
    )

    assert seen == ["get_json_object(raw.payload, '$.election.electionDay') >= '2026-11-10'"]
    # 91 against a like-for-like 100 clears the 90% floor and lands the marker.
    assert inserted[-1][0].requested_id == 0


def test_the_last_complete_size_applies_a_baseline_filter():
    connection = FakeConnection([(5,)])
    assert read_last_complete_size(connection, "cat", "src", "race_future", "raw.x >= '2026-01-01'") == 5
    sql = connection._cursor.executed[-1][0]
    assert sql.endswith("WHERE raw.payload IS NOT NULL AND raw.x >= '2026-01-01'")


def test_only_race_future_filters_its_shrink_baseline():
    assert {name for name, spec in ENTITY_SPECS.items() if spec.shrink_baseline_filter} == {"race_future"}
