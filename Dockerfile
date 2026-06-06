FROM apache/spark:3.5.0-python3

WORKDIR /app

USER root

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src /app/src
COPY data /app/data

RUN mkdir -p /app/outputs && chown -R spark:spark /app/outputs
ENV PYTHONPATH="${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j-0.10.9.7-src.zip:/app"

USER spark

ENTRYPOINT ["python3", "-m", "src.main"]
