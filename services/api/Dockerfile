FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY libs/ ./libs/
COPY services/api/ ./services/api/
RUN pip install --no-cache-dir -e .[api]
EXPOSE 8080
CMD ["uvicorn", "services.api.main:app", "--host", "0.0.0.0", "--port", "8080"]
