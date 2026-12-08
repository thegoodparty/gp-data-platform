# The image VpcEcsTaskOperator runs in our VPC (data-platform-jobs in ECR).
# Built from airflow/astro/include, so the steps run the same code the DAG
# tests cover. Build context: airflow/; see vpc-jobs-container.yml.
FROM python:3.14-slim

COPY vpc-jobs/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

RUN useradd --create-home --uid 10001 job
WORKDIR /app
COPY astro/include/ /app/include/

ARG GIT_SHA=""
ENV GIT_SHA=$GIT_SHA \
    PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

USER job
# The task's command override supplies the step and its arguments.
ENTRYPOINT ["python", "-m", "include.custom_functions.election_api_steps"]
CMD ["--help"]
