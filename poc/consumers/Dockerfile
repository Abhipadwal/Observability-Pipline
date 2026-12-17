FROM python:3.12-slim
WORKDIR /app
COPY consumers/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && mkdir /data /feedback && chown 10001:10001 /data /feedback
COPY pressure/control.py consumers/consumer.py consumers/write_pb2.py ./
USER 10001:10001
ENTRYPOINT ["python","-u","consumer.py"]
