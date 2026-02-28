FROM python:3.11-slim

WORKDIR /opt/app

ENV PYTHONPATH=/opt:$PYTHONPATH
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

COPY ./requirements.txt ./
RUN  pip install --upgrade pip && pip install -r requirements.txt --no-cache-dir
