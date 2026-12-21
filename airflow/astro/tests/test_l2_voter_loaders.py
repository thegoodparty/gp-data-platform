"""Tests for the L2 SFTP -> S3 -> Databricks loader."""

import io
import zipfile
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from include.custom_functions import l2_voter_loaders
from include.custom_functions.l2_voter_loaders import (
    EXPIRED_DIR,
    EXPIRED_FOLDER,
    SOURCE_GROUPS,
    list_remote_sources,
    load_table,
    plan_loads,
    plan_transfers,
    source_file_type,
    sync_source,
    table_loaded_at,
)

BASE = "VM2--MO--2026-08-03"
MODIFIED = datetime(2026, 8, 3, 20, 0, tzinfo=UTC)
MODIFIED_TS = MODIFIED.timestamp()
STAGED = MODIFIED + timedelta(minutes=30)
UNIFORM_BASE = "VM2Uniform--MO--2026-08-03"
UNIFORM = f"{UNIFORM_BASE}.tab"
UNIFORM_MEMBERS = [UNIFORM, f"{UNIFORM_BASE}_DataDictionary.csv"]

VOTE_HISTORY_ROWS = b"LALVOTERID\tGeneral_2024\nLALMO1\tY\n"
MEMBERS = [
    f"{BASE}-VOTEHISTORY.tab",
    f"{BASE}-VOTEHISTORY_DataDictionary.csv",
]
# L2 keeps shipping these inside the VM2 archive. None of them may reach S3.
UNSTAGED = [
    f"{BASE}-DEMOGRAPHIC.tab",
    f"{BASE}-DEMOGRAPHIC_DataDictionary.csv",
    f"{BASE}-DEMOGRAPHIC-FillRate.tab",
]

# One real archive name per group. A group added without one fails the grammar test below.
ARCHIVE_SAMPLES = {
    "VM2": f"{BASE}.zip",
    "VM2Uniform": f"{UNIFORM_BASE}.zip",
    "HaystaqFlags": "mo_haystaqdnaflags_20260520.tab.zip",
    "HaystaqScores": "mo_haystaqdnascores_20260520.tab.zip",
}


def _data_dictionary(footer_rows: int) -> bytes:
    preamble = "".join(f"preamble {n}\n" for n in range(15))
    body = "Field,Description\nLALVOTERID,Voter id\nZip,ZIP code\n"
    footer = "".join(f"legend {n}\n" for n in range(footer_rows))
    return (preamble + body + footer).encode()


@pytest.fixture
def vm2_archive() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(UNSTAGED[0], b"LALVOTERID\tZip\nLALMO1\t01854\n")
        archive.writestr(UNSTAGED[1], _data_dictionary(24))
        archive.writestr(UNSTAGED[2], b"ignored\n")
        archive.writestr(MEMBERS[0], VOTE_HISTORY_ROWS)
        archive.writestr(MEMBERS[1], _data_dictionary(4))
    return buffer.getvalue()


@pytest.fixture
def uniform_archive() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(UNIFORM_MEMBERS[0], b"LALVOTERID\tZip\nLALMO1\t01854\n")
        archive.writestr(UNIFORM_MEMBERS[1], _data_dictionary(24))
    return buffer.getvalue()


class FakeAttributes:
    def __init__(self, filename, st_size=1024, st_mtime=MODIFIED_TS):
        self.filename = filename
        self.st_size = st_size
        self.st_mtime = st_mtime


class FakeSFTPClient:
    """Stands in for paramiko: get() copies the payload to the local path."""

    def __init__(self, payload: bytes = b"", listings: dict | None = None, missing: set | None = None):
        self.payload = payload
        self.listings = listings or {}
        self.missing = missing or set()

    def listdir_attr(self, remote_dir):
        if remote_dir in self.missing:
            # What paramiko raises for SFTP_NO_SUCH_FILE.
            raise FileNotFoundError(2, "No such file")
        return self.listings.get(remote_dir, [])

    def get(self, remotepath, localpath, **kwargs):
        with open(localpath, "wb") as handle:
            handle.write(self.payload)


class FakeS3Client:
    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def put_object(self, Bucket, Key, Body):
        self.objects[Key] = Body

    def upload_fileobj(self, fileobj, Bucket, Key, Config=None):
        self.objects[Key] = fileobj.read()


class FakeCursor:
    def __init__(self, rows=()):
        self.rows = list(rows)
        self.executed = []

    def execute(self, query, parameters=None):
        self.executed.append((query, parameters))

    def fetchall(self):
        return self.rows

    def close(self):
        pass


class FakeConnection:
    def __init__(self, rows=()):
        self.cursor_obj = FakeCursor(rows)

    def cursor(self):
        return self.cursor_obj


def _source(
    members=None, file_name=f"{BASE}.zip", folder="MO", size=1024, group="VM2", remote_dir="/VMFiles"
):
    return {
        "group": group,
        "folder": folder,
        "remote_path": f"{remote_dir}/{file_name}",
        "members": members,
        "size_bytes": size,
        "modified_at": MODIFIED.isoformat(),
    }


def _list(listings, missing=None):
    return list_remote_sources(FakeSFTPClient(listings=listings, missing=missing))


class TestListRemoteSources:
    def test_only_the_newest_publication_per_state(self):
        """L2 leaves superseded archives in place, and only the newest ever becomes a table."""
        sources = _list(
            {"/VMFiles": [FakeAttributes(f"{BASE}.zip"), FakeAttributes("VM2--MO--2026-07-27.zip")]}
        )
        assert [source["remote_path"] for source in sources] == [f"/VMFiles/{BASE}.zip"]

    def test_missing_expired_dir_does_not_block_the_archives(self):
        """The expired feed is auxiliary, so losing its directory must not cost us 51 states."""
        sources = _list({"/VMFiles": [FakeAttributes(f"{BASE}.zip")]}, missing={EXPIRED_DIR})
        assert [source["folder"] for source in sources] == ["MO"]

    def test_missing_archive_dir_raises(self):
        """A fixed L2 directory disappearing is an alarm, not a quiet zero-work success."""
        with pytest.raises(FileNotFoundError):
            _list({}, missing={"/VMFiles"})

    def test_missing_mtime_forces_a_copy(self):
        """Nothing to compare against, so the staged copy cannot be assumed current."""
        sources = _list({EXPIRED_DIR: [FakeAttributes("Manual_ID_Omits.tab", st_mtime=None)]})

        assert [(s["folder"], s["modified_at"]) for s in sources] == [(EXPIRED_FOLDER, None)]
        assert plan_transfers(sources, {f"{EXPIRED_FOLDER}/Manual_ID_Omits.tab": STAGED}) == sources

    def test_every_group_classifies_its_members_to_their_declared_type(self):
        """SOURCE_GROUPS names every table we load. A member we stage but cannot classify never loads."""
        listings: dict[str, list] = {}
        for group, file_name in ARCHIVE_SAMPLES.items():
            listings.setdefault(SOURCE_GROUPS[group]["remote_dir"], []).append(FakeAttributes(file_name))
        sources = _list(listings)

        assert {source["group"] for source in sources} == set(SOURCE_GROUPS)
        for source in sources:
            # Haystaq spells the state lowercase; S3 and the table name want one spelling.
            assert source["folder"] == "MO"
            declared = list(SOURCE_GROUPS[source["group"]]["members"].values())
            assert [source_file_type(member) for member in source["members"]] == declared

    def test_archive_extras_are_not_voter_files(self):
        """The VM2 archive also carries the demographic family and a FillRate report."""
        assert [source_file_type(name) for name in UNSTAGED] == [None, None, None]


class TestPlanTransfers:
    """The diff is the whole idempotency story: no manifest, just S3 against the SFTP listing."""

    def test_fully_staged_source_is_a_noop(self):
        assert plan_transfers([_source(MEMBERS)], {f"MO/{member}": STAGED for member in MEMBERS}) == []

    def test_missing_or_partly_staged_source_is_pending(self):
        """Requiring every member retries a run that died mid-archive."""
        partial = {f"MO/{member}": STAGED for member in MEMBERS[:-1]}
        assert plan_transfers([_source(MEMBERS)], partial) == [_source(MEMBERS)]
        assert plan_transfers([_source(MEMBERS)], {}) == [_source(MEMBERS)]

    def test_stale_staged_copy_is_pending(self):
        """L2 republishes under the same dated name, so this is how a new edition gets picked up."""
        stale = {f"MO/{member}": MODIFIED - timedelta(minutes=30) for member in MEMBERS}
        assert plan_transfers([_source(MEMBERS)], stale) == [_source(MEMBERS)]
        # Staged at exactly the mtime is current; calling that stale would recopy 179 GB a night.
        assert plan_transfers([_source(MEMBERS)], {f"MO/{m}": MODIFIED for m in MEMBERS}) == []


class TestSyncSource:
    def _sync(self, payload, source, tmp_path):
        s3_client = FakeS3Client()
        return s3_client, sync_source(
            sftp_client=FakeSFTPClient(payload),
            s3_client=s3_client,
            bucket="bucket",
            prefix="staging/prod",
            source=source,
            staging_dir=str(tmp_path),
        )

    def test_uploads_expected_members_and_trims_the_dictionaries(self, vm2_archive, tmp_path):
        """Demographic and FillRate are in the zip and must not be staged; the dictionary carries L2's legend."""
        s3_client, keys = self._sync(vm2_archive, _source(MEMBERS), tmp_path)

        assert keys == [f"staging/prod/MO/{member}" for member in MEMBERS]
        assert s3_client.objects[f"staging/prod/MO/{MEMBERS[0]}"] == VOTE_HISTORY_ROWS
        assert [name for name in UNSTAGED if f"staging/prod/MO/{name}" in s3_client.objects] == []
        written = s3_client.objects[f"staging/prod/MO/{MEMBERS[1]}"].decode()
        assert written.splitlines() == ["Field,Description", "LALVOTERID,Voter id", "Zip,ZIP code"]

    def test_trims_the_uniform_dictionary(self, uniform_archive, tmp_path):
        """Uniform's is the only 24-row legend we still stage, and it ships in its own archive."""
        source = _source(UNIFORM_MEMBERS, f"{UNIFORM_BASE}.zip", group="VM2Uniform", remote_dir="/VM2Uniform")
        s3_client, keys = self._sync(uniform_archive, source, tmp_path)

        assert keys == [f"staging/prod/MO/{member}" for member in UNIFORM_MEMBERS]
        written = s3_client.objects[f"staging/prod/MO/{UNIFORM_MEMBERS[1]}"].decode()
        assert written.splitlines() == ["Field,Description", "LALVOTERID,Voter id", "Zip,ZIP code"]

    def test_refuses_an_archive_larger_than_the_free_space(self, monkeypatch, tmp_path):
        """The precheck is what makes download-to-disk viable on a fixed 10 GiB worker."""
        monkeypatch.setattr(l2_voter_loaders.shutil, "disk_usage", lambda _: SimpleNamespace(free=1_000_000))
        with pytest.raises(ValueError, match="GB is free"):
            self._sync(b"", _source(MEMBERS, size=9_000_000_000), tmp_path)
        assert not list(tmp_path.iterdir())

    def test_archive_missing_a_member_raises_and_leaves_no_file(self, tmp_path):
        """A partial L2 publication must fail loudly, and not leak GBs on a fixed 10 GiB worker."""
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr(MEMBERS[0], VOTE_HISTORY_ROWS)
        with pytest.raises(ValueError, match="did not contain"):
            self._sync(buffer.getvalue(), _source(MEMBERS), tmp_path)
        assert not list(tmp_path.iterdir())

    def test_plain_file_is_copied_as_is(self, tmp_path):
        source = _source(["Manual_ID_Omits.tab"], "Manual_ID_Omits.tab", folder=EXPIRED_FOLDER)
        s3_client, keys = self._sync(VOTE_HISTORY_ROWS, source, tmp_path)

        assert keys == [f"staging/prod/{EXPIRED_FOLDER}/Manual_ID_Omits.tab"]
        assert s3_client.objects[keys[0]] == VOTE_HISTORY_ROWS


class TestPlanLoads:
    def test_current_table_is_a_noop(self):
        staged, loaded = {f"MO/{UNIFORM}": STAGED}, {"l2_s3_mo_uniform": STAGED + timedelta(hours=8)}
        assert plan_loads(staged, loaded) == []

    def test_only_the_newest_snapshot_per_table_is_loaded(self):
        """S3 retains every dated snapshot; loading an older one would regress a table."""
        staged = {
            "MO/VM2Uniform--MO--2026-07-27.tab": STAGED - timedelta(days=7),
            f"MO/{UNIFORM}": STAGED,
        }
        assert plan_loads(staged, {}) == [
            {"folder": "MO", "source_file_name": UNIFORM, "table_name": "l2_s3_mo_uniform"}
        ]

    def test_haystaq_and_expired_files_map_to_their_own_tables(self):
        """These table names are the contract with the dbt staging models that read them."""
        staged = {
            "MO/mo_haystaqdnascores_20260520.tab": STAGED,
            f"{EXPIRED_FOLDER}/Manual_ID_Omits.tab": STAGED,
        }
        assert [load["table_name"] for load in plan_loads(staged, {})] == [
            "l2_s3_expired_voters",
            "l2_s3_mo_haystaq_dna_scores",
        ]


class TestLoadTable:
    def _load(self, source_file_name):
        connection = FakeConnection()
        load = {"folder": "MO", "source_file_name": source_file_name, "table_name": "l2_s3_mo_vote_history"}
        name = load_table(connection, "cat", "schema", "bucket", "staging/prod", load)
        return name, connection.cursor_obj.executed[0]

    def test_rebuilds_the_named_table_reading_every_column_as_a_string(self):
        """Leading zeros in ZIPs and similar codes only survive with inference off."""
        name, (sql, parameters) = self._load(MEMBERS[0])

        assert name == "cat.schema.l2_s3_mo_vote_history"
        assert "CREATE OR REPLACE TABLE `cat`.`schema`.`l2_s3_mo_vote_history`" in sql
        assert "inferColumnTypes => false" in sql
        # read_files appends a rescued-data column the source tables have never carried.
        assert "EXCEPT (_rescued_data)" in sql
        assert parameters["delimiter"] == "\t"

    def test_vote_history_tables_are_tagged_classified(self):
        """The analyst row filter reads the raw table under a staging view, so it needs the tag."""
        connection = FakeConnection()
        load = {"folder": "MO", "source_file_name": MEMBERS[0], "table_name": "l2_s3_mo_vote_history"}
        load_table(connection, "cat", "schema", "bucket", "staging/prod", load)

        sql = connection.cursor_obj.executed[1][0]
        assert sql == "ALTER TABLE `cat`.`schema`.`l2_s3_mo_vote_history` SET TAGS ('classified' = 'true')"

    def test_other_tables_are_not_tagged(self):
        connection = FakeConnection()
        load = {
            "folder": "MO",
            "source_file_name": MEMBERS[1],
            "table_name": "l2_s3_mo_vote_history_data_dictionary",
        }
        load_table(connection, "cat", "schema", "bucket", "staging/prod", load)

        assert len(connection.cursor_obj.executed) == 1

    def test_csv_members_get_a_comma(self):
        assert self._load(MEMBERS[1])[1][1]["delimiter"] == ","

    def test_the_staged_path_is_bound_not_interpolated(self):
        """A staged name reaches Databricks as data, so it cannot alter the statement."""
        _, (sql, parameters) = self._load("evil'; drop table x; --.tab")

        assert "drop table" not in sql
        assert parameters["path"] == "s3://bucket/staging/prod/MO/evil'; drop table x; --.tab"


def test_naive_load_timestamps_become_utc():
    """The connector returns naive datetimes; comparing them to S3's aware ones would raise."""
    connection = FakeConnection([("l2_s3_mo_uniform", datetime(2026, 8, 3, 20, 0))])
    loaded_at = table_loaded_at(connection, "cat", "schema")

    assert loaded_at["l2_s3_mo_uniform"].tzinfo is UTC
    assert loaded_at["l2_s3_mo_uniform"] < STAGED
