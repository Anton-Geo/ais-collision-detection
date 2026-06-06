FROM jupyter/pyspark-notebook:spark-3.5.0

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src /app/src
COPY data /app/data

ENV SPARK_HOME=/usr/local/spark
ENV PYTHONPATH=/app:/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip

ENTRYPOINT ["/opt/conda/bin/python", "-m", "src.main"]
