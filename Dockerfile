FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --create-home appuser
COPY --chown=appuser:appuser apppulse/ apppulse/
COPY --chown=appuser:appuser scripts/ scripts/
COPY --chown=appuser:appuser tests/ tests/
USER appuser
EXPOSE 8501
CMD ["streamlit", "run", "apppulse/dashboard.py", "--server.address=0.0.0.0", "--server.port=8501", "--browser.gatherUsageStats=false"]
