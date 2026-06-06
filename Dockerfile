FROM spark:3.5.0-python3

WORKDIR /app

USER root

COPY requirements.txt /app/requirements.txt
RUN pip3 install --no-cache-dir -r /app/requirements.txt

COPY src /app/src
COPY data /app/data

ENV PYTHONPATH=/app

ENTRYPOINT ["python3", "-m", "src.main"]
