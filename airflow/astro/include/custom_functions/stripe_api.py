"""Read Stripe objects and land changed rows in `raw.stripe`.

A full re-list of every stream on every run, paged with `limit=100` and `starting_after`, into
append-only snapshot tables. The stream set, the per-stream column lists and the synthetic
`updated` column reproduce the frozen Airbyte `airbyte_source_finance.stripe_api_*` tables, so
dbt can union both sides without changing what downstream sees. Airbyte's event-driven
incremental mode is not reproduced: a re-list sees every current object, and the only column that
differs is `is_deleted`, which stays null on a re-list because Stripe does not return deleted
objects from a list endpoint.

A row that changed since the last completed attempt is the only one landed; the previous state is
read from rows belonging to attempts in `stripe_stream_runs`, so a run that died partway leaves
the previous stream state in force. The completion marker is written last, after the rows.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, NamedTuple

import requests
from include.custom_functions.databricks_utils import execute_with_retry
from requests.adapters import HTTPAdapter

logger = logging.getLogger("airflow.task")

API_BASE = "https://api.stripe.com/v1"
# The version the Airbyte connector pinned; every field set in STREAM_COLUMNS was read at it.
API_VERSION = "2022-11-15"

PAGE_LIMIT = 100
REQUEST_TIMEOUT_SECONDS = (30, 80)
MAX_ATTEMPTS = 5
MAX_BACKOFF_SECONDS = 30.0
MAX_RETRY_AFTER_SECONDS = 120.0
MAX_PAGES = 2_000
# A re-list is authoritative only when it looks complete. An empty listing over a stream that
# already had rows usually means a wrong key or account, and tombstoning every id would leave
# the stream blank until the flag was reset. Fail the task instead: the previous snapshot stays
# readable because no marker is written.
MAX_MISSING_TOMBSTONE_SHARE = 0.5
MIN_MISSING_FOR_SHARE_GUARD = 5

RUNS_TABLE = "stripe_stream_runs"
# The frozen Airbyte schema, read once per stream to tombstone objects that were deleted
# between the 2026-11-16 freeze and the first loader run. Those ids are never in `previous`,
# because nothing landed them, so only the frozen latest row can name them.
FROZEN_SCHEMA = "airbyte_source_finance"
FROZEN_TABLE_PREFIX = "stripe_api_"

# Reading is sequential: Stripe's rate limit is per second, and one task per stream already runs
# several streams in parallel.

# The paths that differ from the stream name, straight from the Airbyte manifest.
STREAM_PATHS: dict[str, str] = {
    "accounts": "accounts",
    "application_fees": "application_fees",
    "application_fees_refunds": "application_fees/{parent_id}/refunds",
    "balance_transactions": "balance_transactions",
    "charges": "charges",
    "checkout_sessions": "checkout/sessions",
    "customer_balance_transactions": "customers/{parent_id}/balance_transactions",
    "customers": "customers",
    "invoice_items": "invoiceitems",
    "invoice_line_items": "invoices/{parent_id}/lines",
    "invoices": "invoices",
    "payouts": "payouts",
    "plans": "plans",
    "prices": "prices",
    "products": "products",
    "promotion_codes": "promotion_codes",
    "refunds": "refunds",
    "subscription_items": "subscription_items",
    "subscription_schedule": "subscription_schedules",
    "subscriptions": "subscriptions",
    "transfer_reversals": "transfers/{parent_id}/reversals",
    "transfers": "transfers",
}

# Request parameters the connector sends on its full-refresh listing. Without the expansions the
# nested blocks come back as ids rather than objects, which reads downstream as empty JSON.
REQUEST_PARAMS: dict[str, dict[str, Any]] = {
    "charges": {"expand[]": "data.refunds"},
    "invoices": {"expand[]": ["data.discounts", "data.total_tax_amounts.tax_rate"]},
    "plans": {"expand[]": "data.tiers"},
    "subscriptions": {"status": "all"},
}


class ChildStream(NamedTuple):
    parent: str
    extra_params: dict[str, str]
    # Field name on the child row, and the parent key it takes its value from.
    added_fields: tuple[tuple[str, str], ...]
    allow_not_found: bool = False


CHILD_STREAMS: dict[str, ChildStream] = {
    "application_fees_refunds": ChildStream(
        parent="application_fees",
        extra_params={},
        added_fields=(("fee", "id"),),
    ),
    "customer_balance_transactions": ChildStream(
        parent="customers",
        extra_params={},
        added_fields=(("customer", "id"),),
        allow_not_found=True,
    ),
    "invoice_line_items": ChildStream(
        parent="invoices",
        extra_params={},
        added_fields=(
            ("invoice_id", "id"),
            ("invoice_created", "created"),
            ("invoice_updated", "updated"),
        ),
    ),
    "subscription_items": ChildStream(
        parent="subscriptions",
        extra_params={"subscription": "{parent_id}"},
        added_fields=(("subscription_updated", "updated"),),
    ),
    "transfer_reversals": ChildStream(
        parent="transfers",
        extra_params={},
        added_fields=(("transfer", "id"),),
    ),
}

# The streams whose list endpoint response carries these columns as vertical keys rather than
# properties. `updated` was synthesized by Airbyte and then stripped for
# customer_balance_transactions, which is why the frozen column exists but is null everywhere.
_STRIPPED_UPDATED_STREAMS = frozenset({"customer_balance_transactions"})

_MAX_INSERT_PARAM_CHARS = 800_000
INSERT_BATCH_ROWS = 200

STREAM_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "accounts": (
        ("id", "STRING"),
        ("type", "STRING"),
        ("email", "STRING"),
        ("object", "STRING"),
        ("company", "STRING"),
        ("country", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("metadata", "STRING"),
        ("settings", "STRING"),
        ("controller", "STRING"),
        ("individual", "STRING"),
        ("capabilities", "STRING"),
        ("requirements", "STRING"),
        ("business_type", "STRING"),
        ("tos_acceptance", "STRING"),
        ("charges_enabled", "BOOLEAN"),
        ("payouts_enabled", "BOOLEAN"),
        ("business_profile", "STRING"),
        ("default_currency", "STRING"),
        ("details_submitted", "BOOLEAN"),
        ("external_accounts", "STRING"),
        ("future_requirements", "STRING"),
    ),
    "application_fees": (
        ("id", "STRING"),
        ("amount", "DECIMAL(38,10)"),
        ("charge", "STRING"),
        ("object", "STRING"),
        ("source", "STRING"),
        ("account", "STRING"),
        ("created", "DECIMAL(38,10)"),
        ("refunds", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("livemode", "BOOLEAN"),
        ("refunded", "BOOLEAN"),
        ("application", "STRING"),
        ("amount_refunded", "DECIMAL(38,10)"),
        ("balance_transaction", "STRING"),
        ("originating_transaction", "STRING"),
    ),
    "application_fees_refunds": (
        ("id", "STRING"),
        ("fee", "STRING"),
        ("amount", "DECIMAL(38,10)"),
        ("object", "STRING"),
        ("created", "DECIMAL(38,10)"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("metadata", "STRING"),
        ("balance_transaction", "STRING"),
    ),
    "balance_transactions": (
        ("id", "STRING"),
        ("fee", "BIGINT"),
        ("net", "BIGINT"),
        ("type", "STRING"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("source", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("currency", "STRING"),
        ("description", "STRING"),
        ("fee_details", "STRING"),
        ("available_on", "BIGINT"),
        ("exchange_rate", "DECIMAL(38,10)"),
        ("sourced_transfers", "STRING"),
        ("reporting_category", "STRING"),
    ),
    "charges": (
        ("id", "STRING"),
        ("card", "STRING"),
        ("paid", "BOOLEAN"),
        ("order", "STRING"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("review", "STRING"),
        ("source", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("dispute", "STRING"),
        ("invoice", "STRING"),
        ("outcome", "STRING"),
        ("refunds", "STRING"),
        ("updated", "BIGINT"),
        ("captured", "BOOLEAN"),
        ("currency", "STRING"),
        ("customer", "STRING"),
        ("disputed", "BOOLEAN"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("refunded", "BOOLEAN"),
        ("application", "STRING"),
        ("description", "STRING"),
        ("destination", "STRING"),
        ("receipt_url", "STRING"),
        ("failure_code", "STRING"),
        ("on_behalf_of", "STRING"),
        ("fraud_details", "STRING"),
        ("receipt_email", "STRING"),
        ("transfer_data", "STRING"),
        ("amount_updates", "STRING"),
        ("payment_intent", "STRING"),
        ("payment_method", "STRING"),
        ("receipt_number", "STRING"),
        ("transfer_group", "STRING"),
        ("amount_captured", "BIGINT"),
        ("amount_refunded", "BIGINT"),
        ("application_fee", "STRING"),
        ("failure_message", "STRING"),
        ("source_transfer", "STRING"),
        ("balance_transaction", "STRING"),
        ("statement_descriptor", "STRING"),
        ("statement_description", "STRING"),
        ("application_fee_amount", "BIGINT"),
        ("payment_method_details", "STRING"),
        ("failure_balance_transaction", "STRING"),
        ("statement_descriptor_suffix", "STRING"),
        ("calculated_statement_descriptor", "STRING"),
    ),
    "checkout_sessions": (
        ("id", "STRING"),
        ("mode", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("amount_total", "BIGINT"),
        ("payment_intent", "STRING"),
    ),
    "customer_balance_transactions": (
        ("id", "STRING"),
        ("type", "STRING"),
        ("amount", "DECIMAL(38,10)"),
        ("object", "STRING"),
        ("created", "BIGINT"),
        ("invoice", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("customer", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("credit_note", "STRING"),
        ("description", "STRING"),
        ("ending_balance", "DECIMAL(38,10)"),
    ),
    "customers": (
        ("id", "STRING"),
        ("name", "STRING"),
        ("cards", "STRING"),
        ("email", "STRING"),
        ("phone", "STRING"),
        ("object", "STRING"),
        ("address", "STRING"),
        ("balance", "BIGINT"),
        ("created", "BIGINT"),
        ("sources", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("discount", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("shipping", "STRING"),
        ("tax_info", "STRING"),
        ("delinquent", "BOOLEAN"),
        ("is_deleted", "BOOLEAN"),
        ("tax_exempt", "STRING"),
        ("test_clock", "STRING"),
        ("description", "STRING"),
        ("default_card", "STRING"),
        ("subscriptions", "STRING"),
        ("default_source", "STRING"),
        ("invoice_prefix", "STRING"),
        ("account_balance", "BIGINT"),
        ("invoice_settings", "STRING"),
        ("preferred_locales", "STRING"),
        ("next_invoice_sequence", "BIGINT"),
        ("tax_info_verification", "STRING"),
    ),
    "invoice_items": (
        ("id", "STRING"),
        ("date", "BIGINT"),
        ("plan", "STRING"),
        ("price", "STRING"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("period", "STRING"),
        ("invoice", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("customer", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("quantity", "BIGINT"),
        ("discounts", "STRING"),
        ("proration", "BOOLEAN"),
        ("tax_rates", "STRING"),
        ("is_deleted", "BOOLEAN"),
        ("test_clock", "STRING"),
        ("description", "STRING"),
        ("unit_amount", "BIGINT"),
        ("discountable", "BOOLEAN"),
        ("subscription", "STRING"),
        ("subscription_item", "STRING"),
        ("unit_amount_decimal", "STRING"),
    ),
    "invoice_line_items": (
        ("id", "STRING"),
        ("plan", "STRING"),
        ("type", "STRING"),
        ("price", "STRING"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("period", "STRING"),
        ("invoice", "STRING"),
        ("margins", "STRING"),
        ("currency", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("quantity", "BIGINT"),
        ("discounts", "STRING"),
        ("proration", "BOOLEAN"),
        ("tax_rates", "STRING"),
        ("invoice_id", "STRING"),
        ("description", "STRING"),
        ("tax_amounts", "STRING"),
        ("discountable", "BOOLEAN"),
        ("invoice_item", "STRING"),
        ("subscription", "STRING"),
        ("invoice_created", "BIGINT"),
        ("invoice_updated", "BIGINT"),
        ("discount_amounts", "STRING"),
        ("proration_details", "STRING"),
        ("subscription_item", "STRING"),
        ("amount_excluding_tax", "BIGINT"),
        ("unit_amount_excluding_tax", "STRING"),
    ),
    "invoices": (
        ("id", "STRING"),
        ("tax", "BIGINT"),
        ("paid", "BOOLEAN"),
        ("lines", "STRING"),
        ("quote", "STRING"),
        ("total", "BIGINT"),
        ("charge", "STRING"),
        ("closed", "BOOLEAN"),
        ("footer", "STRING"),
        ("issuer", "STRING"),
        ("number", "STRING"),
        ("object", "STRING"),
        ("status", "STRING"),
        ("billing", "STRING"),
        ("created", "BIGINT"),
        ("payment", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("customer", "STRING"),
        ("discount", "STRING"),
        ("due_date", "DECIMAL(38,10)"),
        ("forgiven", "BOOLEAN"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("subtotal", "BIGINT"),
        ("attempted", "BOOLEAN"),
        ("discounts", "STRING"),
        ("rendering", "STRING"),
        ("amount_due", "BIGINT"),
        ("is_deleted", "BOOLEAN"),
        ("period_end", "DECIMAL(38,10)"),
        ("test_clock", "STRING"),
        ("amount_paid", "BIGINT"),
        ("application", "STRING"),
        ("description", "STRING"),
        ("invoice_pdf", "STRING"),
        ("tax_percent", "DECIMAL(38,10)"),
        ("account_name", "STRING"),
        ("auto_advance", "BOOLEAN"),
        ("effective_at", "BIGINT"),
        ("from_invoice", "STRING"),
        ("on_behalf_of", "STRING"),
        ("period_start", "DECIMAL(38,10)"),
        ("subscription", "STRING"),
        ("attempt_count", "BIGINT"),
        ("automatic_tax", "STRING"),
        ("custom_fields", "STRING"),
        ("customer_name", "STRING"),
        ("shipping_cost", "STRING"),
        ("transfer_data", "STRING"),
        ("billing_reason", "STRING"),
        ("customer_email", "STRING"),
        ("customer_phone", "STRING"),
        ("default_source", "STRING"),
        ("ending_balance", "BIGINT"),
        ("payment_intent", "STRING"),
        ("receipt_number", "STRING"),
        ("account_country", "STRING"),
        ("account_tax_ids", "STRING"),
        ("amount_shipping", "BIGINT"),
        ("application_fee", "BIGINT"),
        ("latest_revision", "STRING"),
        ("amount_remaining", "BIGINT"),
        ("customer_address", "STRING"),
        ("customer_tax_ids", "STRING"),
        ("paid_out_of_band", "BOOLEAN"),
        ("payment_settings", "STRING"),
        ("shipping_details", "STRING"),
        ("starting_balance", "BIGINT"),
        ("collection_method", "STRING"),
        ("customer_shipping", "STRING"),
        ("default_tax_rates", "STRING"),
        ("rendering_options", "STRING"),
        ("total_tax_amounts", "STRING"),
        ("hosted_invoice_url", "STRING"),
        ("status_transitions", "STRING"),
        ("customer_tax_exempt", "STRING"),
        ("total_excluding_tax", "BIGINT"),
        ("next_payment_attempt", "DECIMAL(38,10)"),
        ("statement_descriptor", "STRING"),
        ("subscription_details", "STRING"),
        ("statement_description", "STRING"),
        ("webhooks_delivered_at", "DECIMAL(38,10)"),
        ("application_fee_amount", "BIGINT"),
        ("default_payment_method", "STRING"),
        ("subtotal_excluding_tax", "BIGINT"),
        ("total_discount_amounts", "STRING"),
        ("last_finalization_error", "STRING"),
        ("pre_payment_credit_notes_amount", "BIGINT"),
        ("post_payment_credit_notes_amount", "BIGINT"),
    ),
    "payouts": (
        ("id", "STRING"),
        ("date", "BIGINT"),
        ("type", "STRING"),
        ("amount", "BIGINT"),
        ("method", "STRING"),
        ("object", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("automatic", "BOOLEAN"),
        ("recipient", "STRING"),
        ("description", "STRING"),
        ("destination", "STRING"),
        ("reversed_by", "STRING"),
        ("source_type", "STRING"),
        ("arrival_date", "BIGINT"),
        ("bank_account", "STRING"),
        ("failure_code", "STRING"),
        ("source_balance", "STRING"),
        ("transfer_group", "STRING"),
        ("amount_reversed", "BIGINT"),
        ("failure_message", "STRING"),
        ("original_payout", "STRING"),
        ("source_transaction", "STRING"),
        ("balance_transaction", "STRING"),
        ("statement_descriptor", "STRING"),
        ("reconciliation_status", "STRING"),
        ("statement_description", "STRING"),
        ("failure_balance_transaction", "STRING"),
    ),
    "plans": (
        ("id", "STRING"),
        ("name", "STRING"),
        ("tiers", "STRING"),
        ("active", "BOOLEAN"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("created", "BIGINT"),
        ("product", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("interval", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("nickname", "STRING"),
        ("is_deleted", "BOOLEAN"),
        ("tiers_mode", "STRING"),
        ("usage_type", "STRING"),
        ("amount_decimal", "STRING"),
        ("billing_scheme", "STRING"),
        ("interval_count", "BIGINT"),
        ("aggregate_usage", "STRING"),
        ("transform_usage", "STRING"),
        ("trial_period_days", "BIGINT"),
        ("statement_descriptor", "STRING"),
        ("statement_description", "STRING"),
    ),
    "prices": (
        ("id", "STRING"),
        ("type", "STRING"),
        ("active", "BOOLEAN"),
        ("object", "STRING"),
        ("created", "BIGINT"),
        ("product", "STRING"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("nickname", "STRING"),
        ("recurring", "STRING"),
        ("is_deleted", "BOOLEAN"),
        ("lookup_key", "STRING"),
        ("tiers_mode", "STRING"),
        ("unit_amount", "DECIMAL(38,10)"),
        ("tax_behavior", "STRING"),
        ("billing_scheme", "STRING"),
        ("custom_unit_amount", "STRING"),
        ("transform_quantity", "STRING"),
        ("unit_amount_decimal", "STRING"),
    ),
    "products": (
        ("id", "STRING"),
        ("url", "STRING"),
        ("name", "STRING"),
        ("type", "STRING"),
        ("active", "BOOLEAN"),
        ("images", "STRING"),
        ("object", "STRING"),
        ("caption", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("features", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("tax_code", "STRING"),
        ("shippable", "BOOLEAN"),
        ("attributes", "STRING"),
        ("is_deleted", "BOOLEAN"),
        ("unit_label", "STRING"),
        ("description", "STRING"),
        ("deactivate_on", "STRING"),
        ("default_price", "STRING"),
        ("package_dimensions", "STRING"),
        ("statement_descriptor", "STRING"),
    ),
    "promotion_codes": (
        ("id", "STRING"),
        ("code", "STRING"),
        ("active", "BOOLEAN"),
        ("coupon", "STRING"),
        ("object", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("customer", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("expires_at", "BIGINT"),
        ("restrictions", "STRING"),
        ("times_redeemed", "BIGINT"),
        ("max_redemptions", "BIGINT"),
    ),
    "refunds": (
        ("id", "STRING"),
        ("amount", "BIGINT"),
        ("charge", "STRING"),
        ("object", "STRING"),
        ("reason", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("metadata", "STRING"),
        ("payment_intent", "STRING"),
        ("receipt_number", "STRING"),
        ("transfer_reversal", "STRING"),
        ("balance_transaction", "STRING"),
        ("destination_details", "STRING"),
        ("source_transfer_reversal", "STRING"),
    ),
    "subscription_items": (
        ("id", "STRING"),
        ("plan", "STRING"),
        ("price", "STRING"),
        ("start", "BIGINT"),
        ("object", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("customer", "STRING"),
        ("discount", "STRING"),
        ("ended_at", "DECIMAL(38,10)"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("quantity", "BIGINT"),
        ("tax_rates", "STRING"),
        ("trial_end", "DECIMAL(38,10)"),
        ("canceled_at", "STRING"),
        ("tax_percent", "DECIMAL(38,10)"),
        ("trial_start", "BIGINT"),
        ("subscription", "STRING"),
        ("billing_thresholds", "STRING"),
        ("current_period_end", "STRING"),
        ("cancel_at_period_end", "BOOLEAN"),
        ("current_period_start", "BIGINT"),
        ("subscription_updated", "BIGINT"),
        ("application_fee_percent", "DECIMAL(38,10)"),
    ),
    "subscription_schedule": (
        ("id", "STRING"),
        ("object", "STRING"),
        ("phases", "STRING"),
        ("status", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("customer", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("test_clock", "STRING"),
        ("application", "STRING"),
        ("canceled_at", "STRING"),
        ("released_at", "STRING"),
        ("completed_at", "STRING"),
        ("end_behavior", "STRING"),
        ("subscription", "STRING"),
        ("current_phase", "STRING"),
        ("default_settings", "STRING"),
        ("renewal_interval", "STRING"),
        ("released_subscription", "STRING"),
    ),
    "subscriptions": (
        ("id", "STRING"),
        ("plan", "STRING"),
        ("items", "STRING"),
        ("object", "STRING"),
        ("status", "STRING"),
        ("billing", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("customer", "STRING"),
        ("discount", "STRING"),
        ("ended_at", "DECIMAL(38,10)"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("quantity", "BIGINT"),
        ("schedule", "STRING"),
        ("cancel_at", "DECIMAL(38,10)"),
        ("trial_end", "DECIMAL(38,10)"),
        ("is_deleted", "BOOLEAN"),
        ("start_date", "BIGINT"),
        ("test_clock", "STRING"),
        ("application", "STRING"),
        ("canceled_at", "DECIMAL(38,10)"),
        ("description", "STRING"),
        ("tax_percent", "DECIMAL(38,10)"),
        ("trial_start", "BIGINT"),
        ("on_behalf_of", "STRING"),
        ("automatic_tax", "STRING"),
        ("transfer_data", "STRING"),
        ("days_until_due", "BIGINT"),
        ("default_source", "STRING"),
        ("latest_invoice", "STRING"),
        ("pending_update", "STRING"),
        ("trial_settings", "STRING"),
        ("invoice_settings", "STRING"),
        ("pause_collection", "STRING"),
        ("payment_settings", "STRING"),
        ("collection_method", "STRING"),
        ("default_tax_rates", "STRING"),
        ("billing_thresholds", "STRING"),
        ("current_period_end", "DECIMAL(38,10)"),
        ("billing_cycle_anchor", "DECIMAL(38,10)"),
        ("cancel_at_period_end", "BOOLEAN"),
        ("cancellation_details", "STRING"),
        ("current_period_start", "BIGINT"),
        ("pending_setup_intent", "STRING"),
        ("default_payment_method", "STRING"),
        ("application_fee_percent", "DECIMAL(38,10)"),
        ("billing_cycle_anchor_config", "STRING"),
        ("pending_invoice_item_interval", "STRING"),
        ("next_pending_invoice_item_invoice", "BIGINT"),
    ),
    "transfer_reversals": (
        ("id", "STRING"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("created", "BIGINT"),
        ("currency", "STRING"),
        ("metadata", "STRING"),
        ("transfer", "STRING"),
        ("source_refund", "STRING"),
        ("balance_transaction", "STRING"),
        ("destination_payment_refund", "STRING"),
    ),
    "transfers": (
        ("id", "STRING"),
        ("date", "BIGINT"),
        ("amount", "BIGINT"),
        ("object", "STRING"),
        ("created", "BIGINT"),
        ("updated", "BIGINT"),
        ("currency", "STRING"),
        ("livemode", "BOOLEAN"),
        ("metadata", "STRING"),
        ("reversed", "BOOLEAN"),
        ("automatic", "BOOLEAN"),
        ("recipient", "STRING"),
        ("reversals", "STRING"),
        ("description", "STRING"),
        ("destination", "STRING"),
        ("source_type", "STRING"),
        ("arrival_date", "BIGINT"),
        ("transfer_group", "STRING"),
        ("amount_reversed", "BIGINT"),
        ("source_transaction", "STRING"),
        ("balance_transaction", "STRING"),
        ("destination_payment", "STRING"),
        ("statement_descriptor", "STRING"),
        ("statement_description", "STRING"),
        ("failure_balance_transaction", "STRING"),
    ),
}


STREAMS: tuple[str, ...] = tuple(STREAM_COLUMNS)
assert len(STREAMS) == 22, f"expected 22 Stripe streams, got {len(STREAMS)}"
assert set(STREAM_PATHS) == set(STREAMS), "STREAM_PATHS must name every stream"
assert set(CHILD_STREAMS) <= set(STREAMS), "CHILD_STREAMS must name only known streams"

RUNS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("run_id", "STRING"),
    ("stream", "STRING"),
    ("started_at", "TIMESTAMP"),
    ("completed_at", "TIMESTAMP"),
    ("record_count", "BIGINT"),
    ("rows_landed", "BIGINT"),
)

_TIMESTAMP_COLUMNS = frozenset({"extracted_at"})


class StripeApiError(RuntimeError):
    """A Stripe call failed or answered something the loader cannot use. Never carries the key."""


@dataclass(frozen=True)
class StripeExtractionConfig:
    """Per-run values, resolved by the DAG at runtime."""

    catalog: str
    schema: str
    api_key: str = field(repr=False)
    run_id: str
    dry_run: bool = False


def _redact(message: str, secret: str | None) -> str:
    if not secret:
        return message
    return message.replace(secret, "***")


def _validate_identifier(name: str, value: str) -> str:
    if not value or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"{name} is not a valid SQL identifier: {value!r}")
    return value


def attempt_run_id(context) -> str:
    """The landing run id for one task attempt, `dag_run_id.try_number`."""
    dag_run_id = context["dag_run"].run_id
    try_number = getattr(context.get("ti") or context.get("task_instance"), "try_number", 1)
    return f"{dag_run_id}.{try_number}"


def make_session() -> requests.Session:
    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=4, pool_maxsize=4)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def split_landing_schema(value: str) -> tuple[str, str]:
    """Split a `catalog.schema` Variable into its validated parts."""
    parts = (value or "").strip().split(".")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"landing schema must be `catalog.schema`, got {value!r}")
    return (
        _validate_identifier("catalog", parts[0]),
        _validate_identifier("schema", parts[1]),
    )


def landing_relation(catalog: str, schema: str, table: str) -> str:
    _validate_identifier("catalog", catalog)
    _validate_identifier("schema", schema)
    return f"`{catalog}`.`{schema}`.`{table}`"


def landing_columns(stream: str) -> tuple[tuple[str, str], ...]:
    """The landed table's columns: loader stamps around the frozen business columns."""
    return (
        ("run_id", "STRING"),
        ("extracted_at", "TIMESTAMP"),
        ("payload_hash", "STRING"),
        *STREAM_COLUMNS[stream],
        ("loaded_at", "TIMESTAMP"),
    )


def _retry_wait(headers: Mapping[str, str], attempt: int) -> float:
    raw = (headers or {}).get("Retry-After") or (headers or {}).get("retry-after")
    if raw:
        try:
            return min(float(raw), MAX_BACKOFF_SECONDS)
        except ValueError:
            pass
    return min(2.0**attempt, MAX_BACKOFF_SECONDS)


def list_objects(
    session,
    api_key: str,
    path: str,
    *,
    params: Mapping[str, Any] | None = None,
    allow_not_found: bool = False,
    page_limit: int = PAGE_LIMIT,
    max_pages: int = MAX_PAGES,
    sleep=time.sleep,
) -> Iterator[dict[str, Any]]:
    """Every object on a Stripe list endpoint, following `starting_after` until it stops."""
    key = (api_key or "").strip()
    if not key:
        raise StripeApiError("the Stripe API key is empty or missing")

    headers = {
        "Authorization": f"Bearer {key}",
        "Stripe-Version": API_VERSION,
        "Accept": "application/json",
    }
    url = f"{API_BASE}/{path}"
    cursor: str | None = None

    for _page in range(max_pages):
        query: dict[str, Any] = dict(params or {})
        query["limit"] = page_limit
        if cursor:
            query["starting_after"] = cursor
        body = _request_list(session, url, path, headers, query, key, allow_not_found, sleep)

        data = body.get("data") or []
        if not data:
            if body.get("has_more"):
                raise StripeApiError(f"GET {path} answered has_more with no rows")
            return
        yield from data

        if not body.get("has_more"):
            return
        next_cursor = data[-1].get("id")
        if not next_cursor:
            raise StripeApiError(f"GET {path} answered has_more with no id on the last row")
        if next_cursor == cursor:
            raise StripeApiError(f"GET {path} did not advance its cursor past {cursor!r}")
        cursor = next_cursor

    raise StripeApiError(f"GET {path} was still paging after {max_pages} pages")


def _request_list(
    session,
    url: str,
    path: str,
    headers: Mapping[str, str],
    query: Mapping[str, Any],
    key: str,
    allow_not_found: bool,
    sleep,
) -> dict[str, Any]:
    for attempt in range(MAX_ATTEMPTS):
        try:
            response = session.request(
                "GET", url, headers=dict(headers), params=dict(query), timeout=REQUEST_TIMEOUT_SECONDS
            )
        except requests.exceptions.RequestException as exc:
            if attempt == MAX_ATTEMPTS - 1:
                raise StripeApiError(
                    f"GET {path} failed after {MAX_ATTEMPTS} attempts: "
                    f"{type(exc).__name__}: {_redact(str(exc), key)}"
                ) from None
            sleep(_retry_wait({}, attempt))
            continue

        status = response.status_code
        if status == 429 or status >= 500:
            if attempt == MAX_ATTEMPTS - 1:
                raise StripeApiError(f"GET {path} answered {status} after {MAX_ATTEMPTS} attempts")
            wait = _retry_wait(response.headers or {}, attempt)
            if wait > MAX_RETRY_AFTER_SECONDS:
                raise StripeApiError(
                    f"GET {path} answered {status} with retry wait {wait:.0f}s beyond the retry budget"
                )
            logger.warning(
                "Stripe GET %s answered %s (attempt %d/%d); retrying in %.1fs",
                path,
                status,
                attempt + 1,
                MAX_ATTEMPTS,
                wait,
            )
            sleep(wait)
            continue

        if status == 404 and allow_not_found:
            return {"data": [], "has_more": False}
        if status >= 400:
            raise StripeApiError(f"GET {path} answered {status}")

        try:
            body = response.json()
        except ValueError:
            raise StripeApiError(f"GET {path} answered {status} with a non-JSON body") from None
        if not isinstance(body, dict):
            raise StripeApiError(f"GET {path} answered with a non-object JSON body")
        return body

    raise StripeApiError(f"GET {path} exhausted its retries")


def _iter_stream(session, api_key: str, stream: str, *, sleep) -> Iterator[dict[str, Any]]:
    child = CHILD_STREAMS.get(stream)
    if child is None:
        yield from list_objects(
            session,
            api_key,
            STREAM_PATHS[stream],
            params=REQUEST_PARAMS.get(stream),
            sleep=sleep,
        )
        return

    parent_stream = child.parent
    for parent in list_objects(
        session,
        api_key,
        STREAM_PATHS[parent_stream],
        params=REQUEST_PARAMS.get(parent_stream),
        sleep=sleep,
    ):
        parent_id = parent.get("id")
        if not parent_id:
            raise StripeApiError(f"{parent_stream}: parent row has no id")
        path = STREAM_PATHS[stream].format(parent_id=parent_id)
        params = {name: template.format(parent_id=parent_id) for name, template in child.extra_params.items()}
        extra = {}
        for name, source in child.added_fields:
            value = parent.get(source)
            if value is None and source == "updated":
                # Invoices and subscriptions do not return `updated`; Airbyte
                # synthesized it from `created` and the frozen child tables carry that.
                value = parent.get("created")
            extra[name] = value
        for record in list_objects(
            session,
            api_key,
            path,
            params=params,
            allow_not_found=child.allow_not_found,
            sleep=sleep,
        ):
            yield {**record, **extra}


def iter_stream_records(session, api_key: str, stream: str, *, sleep=time.sleep) -> Iterator[dict[str, Any]]:
    """Yield raw Stripe records for one stream, child streams listed per parent."""
    if stream not in STREAM_COLUMNS:
        raise ValueError(f"unknown Stripe stream {stream!r}")
    return _iter_stream(session, api_key, stream, sleep=sleep)


def _coerce_value(column_type: str, value: Any) -> Any:
    if value is None:
        return None
    if column_type == "STRING":
        if isinstance(value, dict | list):
            return json.dumps(value, separators=(",", ":"))
        if isinstance(value, bool):
            return "true" if value else "false"
        return str(value)
    if column_type == "BIGINT":
        return int(value)
    if column_type == "BOOLEAN":
        if isinstance(value, str):
            return value.strip().lower() == "true"
        return bool(value)
    if column_type.startswith("DECIMAL"):
        return str(value)
    raise StripeApiError(f"unsupported landing column type {column_type!r}")


def normalize_row(stream: str, record: Mapping[str, Any], *, extracted_epoch: int) -> dict[str, Any]:
    """One Stripe record projected onto the frozen column list, in order."""
    if stream not in STREAM_COLUMNS:
        raise ValueError(f"unknown Stripe stream {stream!r}")

    row: dict[str, Any] = {}
    for name, column_type in STREAM_COLUMNS[stream]:
        if name == "updated" and stream in _STRIPPED_UPDATED_STREAMS:
            value = None
        elif name == "updated":
            value = record.get("updated")
            if value is None:
                value = record.get("created")
            if value is None:
                # Invoice items carry only `date`, with no created or updated. Using the
                # read time would rewrite a real change timestamp on every run.
                value = record.get("date")
            if value is None:
                value = extracted_epoch
        else:
            value = record.get(name)
        row[name] = _coerce_value(column_type, value)
    return row


def payload_hash(row: Mapping[str, Any]) -> str:
    """Digest of one normalized row, ignoring the loader stamps."""
    encoded = json.dumps(row, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _read_time_updated(stream: str, record: Mapping[str, Any]) -> bool:
    """True when `updated` had to be synthesized from the read time.

    Such a value moves every run; hashing it would re-land the whole stream every time.
    """
    if stream in _STRIPPED_UPDATED_STREAMS:
        return False
    if not any(name == "updated" for name, _type in STREAM_COLUMNS[stream]):
        return False
    return record.get("updated") is None and record.get("created") is None and record.get("date") is None


def _hashable_row(stream: str, record: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    if _read_time_updated(stream, record):
        return {name: value for name, value in row.items() if name != "updated"}
    return dict(row)


def read_frozen_rows(connection, catalog: str, stream: str) -> dict[str, dict[str, Any]]:
    """Latest frozen Airbyte row per id for streams that carry `is_deleted`.

    Only ids the frozen side still considered live matter: a later tombstone or re-list
    decides the flag, so this is a tombstone candidate list for the first run, not state.
    """
    if not _has_is_deleted(stream):
        return {}
    columns = [name for name, _type in STREAM_COLUMNS[stream]]
    projection = ", ".join(f"`{name}`" for name in columns)
    frozen = f"`{catalog}`.`{FROZEN_SCHEMA}`.`{FROZEN_TABLE_PREFIX}{stream}`"
    sql = (
        f"SELECT {projection} FROM ("
        f" SELECT {projection},"
        " row_number() over ("
        " partition by `id` order by `_airbyte_extracted_at` desc, `_airbyte_raw_id` desc"
        " ) as _rank"
        f" FROM {frozen}"
        ") AS ranked WHERE `_rank` = 1 AND coalesce(`is_deleted`, false) = false"
    )
    with closing(connection.cursor()) as cursor:
        execute_with_retry(cursor, sql, {}, redact_error_details=True)
        rows = cursor.fetchall() or []
    return {str(row[0]): dict(zip(columns, row, strict=True)) for row in rows}


def read_previous_rows(connection, catalog: str, schema: str, stream: str) -> dict[str, dict[str, Any]]:
    """Newest landed row per id among this stream's completed attempts."""
    relation = landing_relation(catalog, schema, stream)
    runs_relation = landing_relation(catalog, schema, RUNS_TABLE)
    columns = landing_columns(stream)
    projection = ", ".join(f"landed.`{name}`" for name, _type in columns)
    sql = (
        f"SELECT {projection} FROM ("
        f" SELECT {projection},"
        " row_number() over ("
        " partition by landed.`id`"
        " order by landed.`extracted_at` desc, landed.`loaded_at` desc, landed.`run_id` desc"
        " ) as _rank"
        f" FROM {relation} AS landed"
        f" INNER JOIN {runs_relation} AS runs"
        " ON landed.run_id = runs.run_id AND runs.stream = :stream"
        ") AS ranked WHERE `_rank` = 1"
    )
    names = [name for name, _t in columns]
    id_index = names.index("id")
    with closing(connection.cursor()) as cursor:
        execute_with_retry(cursor, sql, {"stream": stream}, redact_error_details=True)
        rows = cursor.fetchall() or []
    return {str(row[id_index]): dict(zip(names, row, strict=True)) for row in rows}


def _has_is_deleted(stream: str) -> bool:
    return any(name == "is_deleted" for name, _type in STREAM_COLUMNS[stream])


def _deleted_row(stream: str, previous: Mapping[str, Any]) -> dict[str, Any]:
    """A deleted object's last known row, marked deleted; a re-list cannot see it."""
    row = {
        name: _coerce_value(column_type, previous.get(name)) for name, column_type in STREAM_COLUMNS[stream]
    }
    row["is_deleted"] = True
    return row


def _select_row(columns: Sequence[tuple[str, str]], index: int) -> str:
    values = []
    for name, column_type in columns:
        if name == "loaded_at":
            expr = "current_timestamp()"
        elif name in _TIMESTAMP_COLUMNS:
            expr = f"cast(:{name}_{index} AS TIMESTAMP)"
        elif column_type == "STRING":
            expr = f":{name}_{index}"
        else:
            expr = f"cast(:{name}_{index} AS {column_type})"
        values.append(f"{expr} AS `{name}`")
    return "SELECT " + ", ".join(values)


def _chunk_rows(
    rows: Sequence[Mapping[str, Any]],
    columns: Sequence[tuple[str, str]],
    max_chars: int = _MAX_INSERT_PARAM_CHARS,
):
    chunk: list[Mapping[str, Any]] = []
    chunk_chars = 0
    for row in rows:
        row_chars = sum(
            len(str(row.get(name)))
            for name, _type in columns
            if name != "loaded_at" and row.get(name) is not None
        )
        if chunk and (chunk_chars + row_chars > max_chars or len(chunk) >= INSERT_BATCH_ROWS):
            yield chunk
            chunk, chunk_chars = [], 0
        chunk.append(row)
        chunk_chars += row_chars
    if chunk:
        yield chunk


def insert_rows(
    connection,
    catalog: str,
    schema: str,
    stream: str,
    rows: Sequence[Mapping[str, Any]],
) -> None:
    if not rows:
        return
    columns = landing_columns(stream)
    relation = landing_relation(catalog, schema, stream)
    column_sql = ", ".join(f"`{name}`" for name, _type in columns)
    with closing(connection.cursor()) as cursor:
        for chunk in _chunk_rows(rows, columns):
            row_selects = []
            parameters: dict[str, Any] = {}
            for index, row in enumerate(chunk):
                row_selects.append(_select_row(columns, index))
                for name, _type in columns:
                    if name == "loaded_at":
                        continue
                    parameters[f"{name}_{index}"] = row.get(name)
            source_sql = " UNION ALL ".join(row_selects)
            sql = f"INSERT INTO {relation} ({column_sql}) SELECT {column_sql} FROM ({source_sql}) AS src"
            execute_with_retry(cursor, sql, parameters=parameters, redact_error_details=True)
    logger.info("%s: landed %d rows", stream, len(rows))


def ensure_landing_tables(connection, catalog: str, schema: str) -> None:
    """Create every landing table if absent; the schema must already exist."""
    _validate_identifier("catalog", catalog)
    _validate_identifier("schema", schema)
    with closing(connection.cursor()) as cursor:
        execute_with_retry(
            cursor,
            "select 1 from system.information_schema.schemata "
            "where catalog_name = :catalog and schema_name = :schema",
            {"catalog": catalog, "schema": schema},
        )
        if cursor.fetchone() is None:
            raise StripeApiError(
                f"landing schema {catalog}.{schema} is missing or inaccessible to the loader"
            )
        for stream in STREAMS:
            column_sql = ", ".join(f"`{name}` {column_type}" for name, column_type in landing_columns(stream))
            execute_with_retry(
                cursor,
                f"CREATE TABLE IF NOT EXISTS {landing_relation(catalog, schema, stream)} "
                f"({column_sql}) CLUSTER BY AUTO",
            )
        runs_sql = ", ".join(f"`{name}` {column_type}" for name, column_type in RUNS_COLUMNS)
        execute_with_retry(
            cursor,
            f"CREATE TABLE IF NOT EXISTS {landing_relation(catalog, schema, RUNS_TABLE)} "
            f"({runs_sql}) CLUSTER BY AUTO",
        )


def write_completion_marker(
    connection,
    catalog: str,
    schema: str,
    run_id: str,
    stream: str,
    started_at: str,
    record_count: int,
    rows_landed: int,
) -> None:
    """Record that one stream's attempt completed. Must be the attempt's last write."""
    relation = landing_relation(catalog, schema, RUNS_TABLE)
    sql = (
        f"INSERT INTO {relation} "
        "(`run_id`, `stream`, `started_at`, `completed_at`, `record_count`, `rows_landed`) "
        "SELECT :run_id_0, :stream_0, cast(:started_at_0 AS TIMESTAMP), current_timestamp(), "
        ":record_count_0, :rows_landed_0 FROM (SELECT 1) AS one "
        f"WHERE NOT EXISTS (SELECT 1 FROM {relation} "
        "WHERE `run_id` = :run_id_0 AND `stream` = :stream_0)"
    )
    with closing(connection.cursor()) as cursor:
        execute_with_retry(
            cursor,
            sql,
            {
                "run_id_0": run_id,
                "stream_0": stream,
                "started_at_0": started_at,
                "record_count_0": record_count,
                "rows_landed_0": rows_landed,
            },
            redact_error_details=True,
        )
    logger.info(
        "%s: completion marker written (records=%d, rows_landed=%d)",
        stream,
        record_count,
        rows_landed,
    )


def extract_stream(
    connection,
    session,
    config: StripeExtractionConfig,
    stream: str,
    *,
    sleep=time.sleep,
) -> dict[str, Any]:
    """Re-list one stream, land its changed rows, then mark completion."""
    if stream not in STREAM_COLUMNS:
        raise ValueError(f"unknown Stripe stream {stream!r}")

    if config.dry_run:
        record_count = sum(
            1
            for record in iter_stream_records(session, config.api_key, stream, sleep=sleep)
            if normalize_row(stream, record, extracted_epoch=0) is not None
        )
        logger.info("dry run: %s read %d records; nothing written", stream, record_count)
        return {"stream": stream, "records": record_count, "dry_run": True}

    started = datetime.now(UTC)
    started_at = started.isoformat()
    extracted_epoch = int(started.timestamp())

    ensure_landing_tables(connection, config.catalog, config.schema)
    previous = read_previous_rows(connection, config.catalog, config.schema, stream)
    frozen = read_frozen_rows(connection, config.catalog, stream)

    record_count = 0
    rows_landed = 0
    landed_hashes: dict[str, str] = {}
    seen: set[str] = set()
    pending: list[dict[str, Any]] = []

    def flush() -> None:
        if pending:
            insert_rows(connection, config.catalog, config.schema, stream, pending)
            pending.clear()

    def land(record_id: str, row: dict[str, Any], digest: str) -> None:
        nonlocal rows_landed
        if previous.get(record_id, {}).get("payload_hash") == digest:
            return
        if landed_hashes.get(record_id) == digest:
            return
        landed_hashes[record_id] = digest
        pending.append(
            {
                "run_id": config.run_id,
                "extracted_at": started_at,
                "payload_hash": digest,
                **row,
            }
        )
        rows_landed += 1
        if len(pending) >= INSERT_BATCH_ROWS:
            flush()

    for record in iter_stream_records(session, config.api_key, stream, sleep=sleep):
        record_count += 1
        row = normalize_row(stream, record, extracted_epoch=extracted_epoch)
        record_id = row.get("id")
        if not record_id:
            raise StripeApiError(f"{stream}: a record came back with no id")
        seen.add(str(record_id))
        land(str(record_id), row, payload_hash(_hashable_row(stream, record, row)))

    # An id a previous completed attempt saw and this re-list did not is either deleted or
    # gone from the list endpoint. Only streams with an `is_deleted` column can carry that,
    # and the tombstone keeps the last known values rather than nulling them.
    if _has_is_deleted(stream):
        # Ids already tombstoned stay out of the guard: they are expected to be absent on
        # every later run, and counting them would make a healthy stream fail once enough
        # of its history was deleted.
        known = {
            record_id: row for record_id, row in {**frozen, **previous}.items() if not row.get("is_deleted")
        }
        missing = [record_id for record_id in known if record_id not in seen]
        if known and record_count == 0:
            raise StripeApiError(
                f"{stream}: the re-list returned no records while {len(known)} ids are live; "
                "refusing to tombstone the whole stream"
            )
        if (
            len(missing) >= MIN_MISSING_FOR_SHARE_GUARD
            and len(missing) / len(known) > MAX_MISSING_TOMBSTONE_SHARE
        ):
            raise StripeApiError(
                f"{stream}: the re-list omitted {len(missing)} of {len(known)} live ids; "
                "refusing to tombstone more than half the stream"
            )
        for record_id in missing:
            tombstone = _deleted_row(stream, known[record_id])
            land(record_id, tombstone, payload_hash(tombstone))

    flush()
    write_completion_marker(
        connection,
        config.catalog,
        config.schema,
        config.run_id,
        stream,
        started_at,
        record_count,
        rows_landed,
    )
    logger.info("%s: %d records read, %d changed rows landed", stream, record_count, rows_landed)
    return {
        "stream": stream,
        "records": record_count,
        "rows_landed": rows_landed,
        "dry_run": False,
    }
