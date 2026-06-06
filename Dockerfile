FROM jupyter/pyspark-notebook:spark-3.5.0

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src /app/src
COPY data /app/data

ENV PYTHONPATH=/app

ENTRYPOINT ["python", "-m", "src.main"]
