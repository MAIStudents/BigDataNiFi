FROM python:3.11-slim
RUN pip install --no-cache-dir 'confluent-kafka==2.8.2' 'psycopg[binary]==3.2.6' 'requests==2.32.3'
WORKDIR /app
COPY producer /app/producer
COPY scripts /app/scripts
COPY sql /app/sql
ENV PYTHONPATH=/app
ENTRYPOINT ["python3", "/app/producer/send.py"]
