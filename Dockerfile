
FROM jupyter/pyspark-notebook:spark-3.5.0

USER root
RUN apt-get update && apt-get install -y wget && \
    wget -P /usr/local/spark/jars/ https://jdbc.postgresql.org/download/postgresql-42.7.3.jar && \
    apt-get purge -y --auto-remove wget
USER jovyan

WORKDIR /home/jovyan/work

COPY requirements.txt .
USER root
RUN pip install -r requirements.txt
USER jovyan

COPY ./src .