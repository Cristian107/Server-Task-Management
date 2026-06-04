FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY protocol.py server.py client.py ./
COPY tasks ./tasks

CMD ["python", "server.py"]

