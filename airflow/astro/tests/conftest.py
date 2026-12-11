"""Load the real Airflow AWS provider before any test module stubs `airflow`.

Several test modules replace `airflow` (and friends) in `sys.modules` with
mocks at import time, so they collect without the Astro runtime. A module
imported after that, like `include.operators.vpc_ecs`, would subclass a mock
and fail with a metaclass conflict. conftest.py is imported before any test
module, so importing it here binds the real classes first.
"""

import include.operators.vpc_ecs  # noqa: F401
