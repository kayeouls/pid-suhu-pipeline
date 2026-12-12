FROM python:3.11-slim
WORKDIR /app
COPY report_api/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY report_api/app.py .
EXPOSE 8001
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8001"]
