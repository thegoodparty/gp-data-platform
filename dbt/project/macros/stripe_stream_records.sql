{#-
    The Stripe streams, combining the frozen Airbyte rows with the rows the
    extract_stripe DAG landed in `raw.stripe`, projected into the Airbyte column
    shape.

    Airbyte stopped loading `airbyte_source_finance.stripe_api_*` on 2026-11-16.
    Nothing produced dated copies of those tables, so they stay readable and are
    the historical half of this union. Landed rows count only when their attempt
    has a completion marker in `stripe_stream_runs`, so an attempt that died
    partway leaves the previous slice in force.

    `is_deleted` is the one column a re-list cannot reproduce: Stripe omits
    deleted objects from list responses, and Airbyte only set the flag from
    deletion events. The loader tombstone carries the flag for ids it saw before.
    Objects deleted between the 2026-11-16 freeze and the first loader run exist
    only in the frozen table, so a frozen-only id (never landed) is marked
    deleted here once the landed live ids cover at least half the frozen live
    ids, which a too-small first listing cannot trigger. The newest row for an
    id decides: a later live re-list clears a previous tombstone, so an id that
    comes back is not stuck deleted.

    Every column list here is the loader's own `STREAM_COLUMNS` order, and the
    cutover test in `dbt/tests` compares both sides so they cannot drift. The
    loader stamps `run_id`, `extracted_at`, `payload_hash` and `loaded_at` onto
    each landed row; `_airbyte_raw_id` takes the payload hash so the staging
    tests' unique and not_null assertions keep a real value.
-#}
{% macro stripe_stream_columns(stream) %}
    {%- set columns = {
        "accounts": (
            "id",
            "type",
            "email",
            "object",
            "company",
            "country",
            "created",
            "updated",
            "metadata",
            "settings",
            "controller",
            "individual",
            "capabilities",
            "requirements",
            "business_type",
            "tos_acceptance",
            "charges_enabled",
            "payouts_enabled",
            "business_profile",
            "default_currency",
            "details_submitted",
            "external_accounts",
            "future_requirements",
        ),
        "application_fees": (
            "id",
            "amount",
            "charge",
            "object",
            "source",
            "account",
            "created",
            "refunds",
            "updated",
            "currency",
            "livemode",
            "refunded",
            "application",
            "amount_refunded",
            "balance_transaction",
            "originating_transaction",
        ),
        "application_fees_refunds": (
            "id",
            "fee",
            "amount",
            "object",
            "created",
            "updated",
            "currency",
            "metadata",
            "balance_transaction",
        ),
        "balance_transactions": (
            "id",
            "fee",
            "net",
            "type",
            "amount",
            "object",
            "source",
            "status",
            "created",
            "currency",
            "description",
            "fee_details",
            "available_on",
            "exchange_rate",
            "sourced_transfers",
            "reporting_category",
        ),
        "charges": (
            "id",
            "card",
            "paid",
            "order",
            "amount",
            "object",
            "review",
            "source",
            "status",
            "created",
            "dispute",
            "invoice",
            "outcome",
            "refunds",
            "updated",
            "captured",
            "currency",
            "customer",
            "disputed",
            "livemode",
            "metadata",
            "refunded",
            "application",
            "description",
            "destination",
            "receipt_url",
            "failure_code",
            "on_behalf_of",
            "fraud_details",
            "receipt_email",
            "transfer_data",
            "amount_updates",
            "payment_intent",
            "payment_method",
            "receipt_number",
            "transfer_group",
            "amount_captured",
            "amount_refunded",
            "application_fee",
            "failure_message",
            "source_transfer",
            "balance_transaction",
            "statement_descriptor",
            "statement_description",
            "application_fee_amount",
            "payment_method_details",
            "failure_balance_transaction",
            "statement_descriptor_suffix",
            "calculated_statement_descriptor",
        ),
        "checkout_sessions": (
            "id",
            "mode",
            "status",
            "created",
            "updated",
            "livemode",
            "metadata",
            "amount_total",
            "payment_intent",
        ),
        "customer_balance_transactions": (
            "id",
            "type",
            "amount",
            "object",
            "created",
            "invoice",
            "updated",
            "currency",
            "customer",
            "livemode",
            "metadata",
            "credit_note",
            "description",
            "ending_balance",
        ),
        "customers": (
            "id",
            "name",
            "cards",
            "email",
            "phone",
            "object",
            "address",
            "balance",
            "created",
            "sources",
            "updated",
            "currency",
            "discount",
            "livemode",
            "metadata",
            "shipping",
            "tax_info",
            "delinquent",
            "is_deleted",
            "tax_exempt",
            "test_clock",
            "description",
            "default_card",
            "subscriptions",
            "default_source",
            "invoice_prefix",
            "account_balance",
            "invoice_settings",
            "preferred_locales",
            "next_invoice_sequence",
            "tax_info_verification",
        ),
        "invoice_items": (
            "id",
            "date",
            "plan",
            "price",
            "amount",
            "object",
            "period",
            "invoice",
            "updated",
            "currency",
            "customer",
            "livemode",
            "metadata",
            "quantity",
            "discounts",
            "proration",
            "tax_rates",
            "is_deleted",
            "test_clock",
            "description",
            "unit_amount",
            "discountable",
            "subscription",
            "subscription_item",
            "unit_amount_decimal",
        ),
        "invoice_line_items": (
            "id",
            "plan",
            "type",
            "price",
            "amount",
            "object",
            "period",
            "invoice",
            "margins",
            "currency",
            "livemode",
            "metadata",
            "quantity",
            "discounts",
            "proration",
            "tax_rates",
            "invoice_id",
            "description",
            "tax_amounts",
            "discountable",
            "invoice_item",
            "subscription",
            "invoice_created",
            "invoice_updated",
            "discount_amounts",
            "proration_details",
            "subscription_item",
            "amount_excluding_tax",
            "unit_amount_excluding_tax",
        ),
        "invoices": (
            "id",
            "tax",
            "paid",
            "lines",
            "quote",
            "total",
            "charge",
            "closed",
            "footer",
            "issuer",
            "number",
            "object",
            "status",
            "billing",
            "created",
            "payment",
            "updated",
            "currency",
            "customer",
            "discount",
            "due_date",
            "forgiven",
            "livemode",
            "metadata",
            "subtotal",
            "attempted",
            "discounts",
            "rendering",
            "amount_due",
            "is_deleted",
            "period_end",
            "test_clock",
            "amount_paid",
            "application",
            "description",
            "invoice_pdf",
            "tax_percent",
            "account_name",
            "auto_advance",
            "effective_at",
            "from_invoice",
            "on_behalf_of",
            "period_start",
            "subscription",
            "attempt_count",
            "automatic_tax",
            "custom_fields",
            "customer_name",
            "shipping_cost",
            "transfer_data",
            "billing_reason",
            "customer_email",
            "customer_phone",
            "default_source",
            "ending_balance",
            "payment_intent",
            "receipt_number",
            "account_country",
            "account_tax_ids",
            "amount_shipping",
            "application_fee",
            "latest_revision",
            "amount_remaining",
            "customer_address",
            "customer_tax_ids",
            "paid_out_of_band",
            "payment_settings",
            "shipping_details",
            "starting_balance",
            "collection_method",
            "customer_shipping",
            "default_tax_rates",
            "rendering_options",
            "total_tax_amounts",
            "hosted_invoice_url",
            "status_transitions",
            "customer_tax_exempt",
            "total_excluding_tax",
            "next_payment_attempt",
            "statement_descriptor",
            "subscription_details",
            "statement_description",
            "webhooks_delivered_at",
            "application_fee_amount",
            "default_payment_method",
            "subtotal_excluding_tax",
            "total_discount_amounts",
            "last_finalization_error",
            "pre_payment_credit_notes_amount",
            "post_payment_credit_notes_amount",
        ),
        "payouts": (
            "id",
            "date",
            "type",
            "amount",
            "method",
            "object",
            "status",
            "created",
            "updated",
            "currency",
            "livemode",
            "metadata",
            "automatic",
            "recipient",
            "description",
            "destination",
            "reversed_by",
            "source_type",
            "arrival_date",
            "bank_account",
            "failure_code",
            "source_balance",
            "transfer_group",
            "amount_reversed",
            "failure_message",
            "original_payout",
            "source_transaction",
            "balance_transaction",
            "statement_descriptor",
            "reconciliation_status",
            "statement_description",
            "failure_balance_transaction",
        ),
        "plans": (
            "id",
            "name",
            "tiers",
            "active",
            "amount",
            "object",
            "created",
            "product",
            "updated",
            "currency",
            "interval",
            "livemode",
            "metadata",
            "nickname",
            "is_deleted",
            "tiers_mode",
            "usage_type",
            "amount_decimal",
            "billing_scheme",
            "interval_count",
            "aggregate_usage",
            "transform_usage",
            "trial_period_days",
            "statement_descriptor",
            "statement_description",
        ),
        "prices": (
            "id",
            "type",
            "active",
            "object",
            "created",
            "product",
            "updated",
            "currency",
            "livemode",
            "metadata",
            "nickname",
            "recurring",
            "is_deleted",
            "lookup_key",
            "tiers_mode",
            "unit_amount",
            "tax_behavior",
            "billing_scheme",
            "custom_unit_amount",
            "transform_quantity",
            "unit_amount_decimal",
        ),
        "products": (
            "id",
            "url",
            "name",
            "type",
            "active",
            "images",
            "object",
            "caption",
            "created",
            "updated",
            "features",
            "livemode",
            "metadata",
            "tax_code",
            "shippable",
            "attributes",
            "is_deleted",
            "unit_label",
            "description",
            "deactivate_on",
            "default_price",
            "package_dimensions",
            "statement_descriptor",
        ),
        "promotion_codes": (
            "id",
            "code",
            "active",
            "coupon",
            "object",
            "created",
            "updated",
            "customer",
            "livemode",
            "metadata",
            "expires_at",
            "restrictions",
            "times_redeemed",
            "max_redemptions",
        ),
        "refunds": (
            "id",
            "amount",
            "charge",
            "object",
            "reason",
            "status",
            "created",
            "updated",
            "currency",
            "metadata",
            "payment_intent",
            "receipt_number",
            "transfer_reversal",
            "balance_transaction",
            "destination_details",
            "source_transfer_reversal",
        ),
        "subscription_items": (
            "id",
            "plan",
            "price",
            "start",
            "object",
            "status",
            "created",
            "customer",
            "discount",
            "ended_at",
            "livemode",
            "metadata",
            "quantity",
            "tax_rates",
            "trial_end",
            "canceled_at",
            "tax_percent",
            "trial_start",
            "subscription",
            "billing_thresholds",
            "current_period_end",
            "cancel_at_period_end",
            "current_period_start",
            "subscription_updated",
            "application_fee_percent",
        ),
        "subscription_schedule": (
            "id",
            "object",
            "phases",
            "status",
            "created",
            "updated",
            "customer",
            "livemode",
            "metadata",
            "test_clock",
            "application",
            "canceled_at",
            "released_at",
            "completed_at",
            "end_behavior",
            "subscription",
            "current_phase",
            "default_settings",
            "renewal_interval",
            "released_subscription",
        ),
        "subscriptions": (
            "id",
            "plan",
            "items",
            "object",
            "status",
            "billing",
            "created",
            "updated",
            "currency",
            "customer",
            "discount",
            "ended_at",
            "livemode",
            "metadata",
            "quantity",
            "schedule",
            "cancel_at",
            "trial_end",
            "is_deleted",
            "start_date",
            "test_clock",
            "application",
            "canceled_at",
            "description",
            "tax_percent",
            "trial_start",
            "on_behalf_of",
            "automatic_tax",
            "transfer_data",
            "days_until_due",
            "default_source",
            "latest_invoice",
            "pending_update",
            "trial_settings",
            "invoice_settings",
            "pause_collection",
            "payment_settings",
            "collection_method",
            "default_tax_rates",
            "billing_thresholds",
            "current_period_end",
            "billing_cycle_anchor",
            "cancel_at_period_end",
            "cancellation_details",
            "current_period_start",
            "pending_setup_intent",
            "default_payment_method",
            "application_fee_percent",
            "billing_cycle_anchor_config",
            "pending_invoice_item_interval",
            "next_pending_invoice_item_invoice",
        ),
        "transfer_reversals": (
            "id",
            "amount",
            "object",
            "created",
            "currency",
            "metadata",
            "transfer",
            "source_refund",
            "balance_transaction",
            "destination_payment_refund",
        ),
        "transfers": (
            "id",
            "date",
            "amount",
            "object",
            "created",
            "updated",
            "currency",
            "livemode",
            "metadata",
            "reversed",
            "automatic",
            "recipient",
            "reversals",
            "description",
            "destination",
            "source_type",
            "arrival_date",
            "transfer_group",
            "amount_reversed",
            "source_transaction",
            "balance_transaction",
            "destination_payment",
            "statement_descriptor",
            "statement_description",
            "failure_balance_transaction",
        ),
    }[stream] -%}
    {{ return(columns) }}
{% endmacro %}


{#-
    Naming the missing relation, so an operator knows which table the loader has
    not created rather than reading a generic union failure.
-#}
{% macro stripe_landing_missing_message(model_name, landing, runs) %}
    {%- set missing = [] -%}
    {%- for relation in [landing, runs] if relation is not none -%}
        {%- if adapter.get_relation(
            relation.database, relation.schema, relation.identifier
        ) is none -%}
            {%- do missing.append(
                relation.database
                ~ "."
                ~ relation.schema
                ~ "."
                ~ relation.identifier
            ) -%}
        {%- endif -%}
    {%- endfor -%}
    {{
        return(
            model_name
            ~ ": a Stripe landing table is missing from the default landing schema: "
            ~ (missing | join(", "))
            ~ ". The extract_stripe DAG writes it; a missing table means the DAG has not run or cannot see the schema."
        )
    }}
{% endmacro %}


{#-
    Whether the landed relations exist yet. Until the loader has run once they do
    not, and the staging models keep serving the frozen Airbyte rows with a log
    line naming the missing relation, so the cutover can merge before activation
    and a build never fails on tables the DAG creates later.
-#}
{% macro stripe_landed_rows_available(landed, runs, model_name) %}
    {%- if not execute -%} {{ return(false) }} {%- endif -%}
    {#- A unit test replaces the two inputs with synthetic row fixtures that have no
        database or schema to look up. Both sides are supplied by the test, so the
        landed branch is present by construction. -#}
    {%- if landed.database is none or landed.schema is none -%}
        {{ return(true) }}
    {%- endif -%}
    {%- set present = (
        adapter.get_relation(
            landed.database, landed.schema, landed.identifier
        )
        is not none
        and adapter.get_relation(
            runs.database, runs.schema, runs.identifier
        )
        is not none
    ) -%}
    {%- if not present -%}
        {{
            log(
                stripe_landing_missing_message(model_name, landed, runs)
                ~ " Reading the frozen Airbyte rows alone.",
                info=True,
            )
        }}
    {%- endif -%}
    {{ return(present) }}
{% endmacro %}


{% macro stripe_stream_records(stream) %}
    {%- set model_name = "stg_airbyte_source_finance__stripe_api_" ~ stream -%}
    {%- set cols = stripe_stream_columns(stream) -%}
    {%- set has_deleted = "is_deleted" in cols -%}
    {%- set landed_table = source("stripe", stream) -%}
    {%- set runs_table = source("stripe", "stripe_stream_runs") -%}
    {%- set frozen_table = source("airbyte_source_finance", "stripe_api_" ~ stream) -%}
    {%- set landed = stripe_landed_rows_available(
        landed_table, runs_table, model_name
    ) %}
    {%- set needs_frozen_deletion = has_deleted and landed %}

    frozen as (
        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            {% for column in cols %} `{{ column }}`, {% endfor %}
            cast(null as timestamp) as _loaded_at
            {% if needs_frozen_deletion %}, 'frozen' as _side {% endif %}
        from {{ frozen_table }}
    ),
    {% if landed %}
        landed as (
            select
                landed_row.`payload_hash` as _airbyte_raw_id,
                landed_row.`extracted_at` as _airbyte_extracted_at,
                '{"sync_id":null,"changes":[]}' as _airbyte_meta,
                cast(0 as bigint) as _airbyte_generation_id,
                {% for column in cols %} landed_row.`{{ column }}`, {% endfor %}
                landed_row.`loaded_at` as _loaded_at
                {% if needs_frozen_deletion %}, 'landed' as _side {% endif %}
            from {{ landed_table }} as landed_row
            inner join
                {{ runs_table }} as runs_marker
                on landed_row.`run_id` = runs_marker.`run_id`
                and runs_marker.`stream` = '{{ stream }}'
        ),
    {% endif %}
    unified as (
        select *
        from frozen
        {% if landed %}
            union all
            select *
            from landed
        {% endif %}
    ),
    {% if needs_frozen_deletion %}
        {#- A first run that listed nothing, or a tiny slice of the stream, must not
            mark the whole frozen history deleted. Same half-the-stream threshold as
            the loader, and at least one live landed id is required. -#}
        stream_status as (
            select
                (
                    count(
                        distinct case
                            when _side = 'landed' and not coalesce(is_deleted, false)
                            then id
                        end
                    )
                    * 2
                    >= count(
                        distinct case
                            when _side = 'frozen' and not coalesce(is_deleted, false)
                            then id
                        end
                    )
                )
                and count(
                    distinct case
                        when _side = 'landed' and not coalesce(is_deleted, false)
                        then id
                    end
                )
                > 0 as _frozen_deletion_trusted
            from unified
        ),
    {% endif %}
    ranked as (
        select
            unified.*
            {% if needs_frozen_deletion %}
                , stream_status._frozen_deletion_trusted
            {% endif %},
            row_number() over (
                partition by id
                order by
                    _airbyte_extracted_at desc,
                    _loaded_at desc nulls last,
                    _airbyte_raw_id desc
            ) as _row_rank
        from unified
        {% if needs_frozen_deletion %} cross join stream_status {% endif %}
    ),
    source as (
        select
            * except (
                _row_rank,
                _loaded_at
                {% if needs_frozen_deletion %}
                    , is_deleted, _side, _frozen_deletion_trusted
                {% endif %}
            )
            {% if needs_frozen_deletion %}
                ,
                case
                    when
                        coalesce(is_deleted, false)
                        or (_side = 'frozen' and _frozen_deletion_trusted)
                    then cast(true as boolean)
                    else is_deleted
                end as is_deleted
            {% endif %}
        from ranked
        where _row_rank = 1
    ),
{%- endmacro %}
