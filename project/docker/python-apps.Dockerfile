# Small image shared by the data-prep job, the Kafka producer and the archive consumer.
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY docker/python-requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY prepare/ /app/prepare/
COPY producer/ /app/producer/
COPY archiver/ /app/archiver/
