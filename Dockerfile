FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipepulse ./pipepulse
COPY contracts ./contracts

EXPOSE 8000
CMD ["uvicorn", "pipepulse.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
