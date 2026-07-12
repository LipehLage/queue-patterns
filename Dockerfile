FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY queue_patterns/ queue_patterns/

ENTRYPOINT ["python", "-m", "queue_patterns"]
CMD ["consume"]
