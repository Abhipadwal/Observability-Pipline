FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.12.0 && mkdir /feedback && chown 10001:10001 /feedback
COPY *.py ./
USER 10001:10001
ENTRYPOINT ["python","-u"]
