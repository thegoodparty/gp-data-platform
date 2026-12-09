# The image VpcEcsTaskOperator runs in our VPC (data-platform-jobs in ECR).
# It holds airflow/astro/include whole, which is what its tag is the digest
# of (vpc_jobs/image_tag.py). Build context: airflow/astro; see
# vpc-jobs-container.yml.
FROM python:3.14-slim

COPY include/vpc_jobs/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

RUN useradd --create-home --uid 10001 job
WORKDIR /app
COPY include/ /app/include/

ARG GIT_SHA=""
ENV GIT_SHA=$GIT_SHA \
    PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

USER job
# The task's command override supplies the step and its arguments.
ENTRYPOINT ["python", "-m", "include.custom_functions.election_api_steps"]
CMD ["--help"]
