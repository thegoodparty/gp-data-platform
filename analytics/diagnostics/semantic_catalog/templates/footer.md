## How governance works

The flow, from a definition change to an approved metric:

| Stage | What happens |
|---|---|
| **1. Author** | Edit the metric in its dbt semantic YAML (`sem_*.yml`), regenerate the catalog, and open a pull request. If you changed how the number is computed, state its new value in the PR body. |
| **2. Merge** | Normal review in this repo. The change is live in the warehouse from here. |
| **3. Refresh** (automatic, Mon and Thu) | omni copies the Win and Serve `sem_*.yml` files into its own repo. |
| **4. Approve** | If a governed metric changed, omni's Analytics Approval check holds the refresh until a designated Product or Analytics approver signs off, and tags the approvers once in #data-alignment. |

The same omni check blocks, before merge, any product change to an event a
governed metric counts. That is where most breaks start.

## What this means for you

- **Using a metric?** The definition in the catalog above is the governed one.
  A metric marked retired is kept for history only.
- **Need a new metric, or a change to one?** Open a pull request editing the
  metric's `sem_*.yml`. If you changed how the number is computed, put its new
  value in the PR body; nothing else can compute it for you.
- **Changing what an event means or where it fires in the product?** omni asks
  you why in the pull request, and asks an approver if a governed metric counts
  that event.
- **Questions?** Post in #data-alignment.
