FROM python:3.12-slim

# gcc/g++ are required by some spaCy transitive deps' wheel fallback paths.
RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc g++ \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml ./
COPY libs/ ./libs/
COPY services/nlp_service/ ./services/nlp_service/

RUN pip install --no-cache-dir -e .[nlp]

# Bake the spaCy model into the image so cold start is fast and offline runs
# work (Risk #3: runtime download breaks on first request and adds latency).
RUN python -m spacy download en_core_web_sm

CMD ["python", "-m", "services.nlp_service.main"]
