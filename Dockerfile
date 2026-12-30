FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY LICENSE NOTICE ./
COPY rtl_433_iotdb_relay.py .

EXPOSE 1433/udp

ENTRYPOINT ["python", "rtl_433_iotdb_relay.py"]
