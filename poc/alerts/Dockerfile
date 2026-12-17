FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.12.0 && mkdir /data && chown 10001:10001 /data
COPY notify.py .
USER 10001:10001
ENTRYPOINT ["python","-u","notify.py"]
