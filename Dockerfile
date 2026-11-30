FROM python:3.13-slim AS build

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --prefix=/install .

FROM python:3.13-slim

RUN useradd --create-home --uid 10001 toolgate
COPY --from=build /install /usr/local
WORKDIR /app
COPY migrations ./migrations
COPY src ./src
COPY bench ./bench

USER toolgate
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app/src

EXPOSE 8000

# One image, three entrypoints. The command picks which process this is:
#   python -m toolgate              the API
#   python -m toolgate.worker       a worker
#   python -m toolgate.dispatcher   the outbox dispatcher
CMD ["python", "-m", "toolgate"]
