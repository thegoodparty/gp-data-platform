# ml

Copies the registered models named in `models.yaml` into
`goodparty_data_catalog.model_predictions` and points each one's `production`
alias at the version the manifest names. A job runs it after the manifest
merges, as the `transformer` service principal.

## Why a manifest

Research registers a model in a dev schema. Promoting it is a pull request that
changes one `version` number, so every model prod serves was reviewed first.
People no longer need CREATE_MODEL on the target schema; model ownership is what
controls updates.

## Promoting

1. Build and register the model in a dev schema. Register the MLflow model that
   `log_model` wrote, never a bare `.pkl`, so the package pins travel with it.
2. Set `source` to that registered model and `version` to the version to serve.
3. Merge the pull request, then start the promote job by hand.
4. Run it again with `--dry-run` first if you want to see the plan.

A version already in the target is found by its `promoted_from` tag and only
re-aliased, so re-running is safe. Rolling back is restoring the previous entry,
`source` and `version` both, and running the job again: version numbers belong
to the model they came from, so an old number under a new source selects a
different artifact. The turnout and openness scorers follow the alias, so that
restores what they load.

## Running locally

```bash
cd ml
uv sync
uv run python promote_models.py --dry-run
```

Both commands use the ambient Databricks auth, so no token or host goes in the
environment. `--manifest` points at another file; it defaults to `models.yaml`
beside the script.

## Viability

`int__civics_viability_scoring` loads the newest version of the five viability
models and ignores the alias, so setting `production` on them changes nothing
that scorer reads. Rolling one back needs that scorer to load `production`
first, which is a change to the scorer. The alias is set anyway so the manifest
describes what prod serves, and so a later scorer change has something to read.

## Tags

The turnout scorers read `lightgbm_version` and `model_family` off the
registered model, and `prediction_interval_params` off the version they resolve.
A copy carries the source version's tags, and the source model's tags go onto a
target registered model this run creates. A target that already exists keeps its
own tags.
