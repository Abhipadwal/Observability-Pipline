FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && mkdir /data && chown 10001:10001 /data
COPY consumer.py write_pb2.py ./
USER 10001:10001
ENTRYPOINT ["python","-u","consumer.py"]
