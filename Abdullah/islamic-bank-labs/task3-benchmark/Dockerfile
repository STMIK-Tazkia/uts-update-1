FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /lab

COPY task3-benchmark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY . /lab

WORKDIR /lab/task3-benchmark

# The container is used with `docker compose run --rm loader <command>`.
CMD ["sleep", "infinity"]
