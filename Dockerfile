FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY social_confluence ./social_confluence
RUN pip install --no-cache-dir ".[postgres,parquet]" && useradd --uid 10001 --create-home confluence && mkdir data && chown confluence data
USER confluence
EXPOSE 8766
CMD ["python", "-m", "social_confluence", "serve", "--host", "0.0.0.0", "--port", "8766"]
