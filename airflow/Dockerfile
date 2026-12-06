FROM apache/airflow:3.3.1-python3.12

RUN pip install --no-cache-dir uv

WORKDIR /opt/news-pipeline

COPY --chown=airflow:root pyproject.toml uv.lock ./
COPY --chown=airflow:root src ./src
COPY --chown=airflow:root dbt ./dbt
COPY --chown=airflow:root alembic.ini ./
COPY --chown=airflow:root alembic ./alembic

RUN uv sync --frozen --no-dev

ENV PATH="/opt/news-pipeline/.venv/bin:${PATH}"
ENV PYTHONPATH="/opt/news-pipeline/src:${PYTHONPATH}"
