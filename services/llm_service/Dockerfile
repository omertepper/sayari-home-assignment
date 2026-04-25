FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY libs/ ./libs/
COPY services/llm_service/ ./services/llm_service/
RUN pip install --no-cache-dir -e .[llm]
CMD ["python", "-m", "services.llm_service.main"]
