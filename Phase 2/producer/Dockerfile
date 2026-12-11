FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.*
COPY *.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "producer.py"]
