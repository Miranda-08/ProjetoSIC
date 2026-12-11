FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir kafka-python==2.3.1
COPY simulator/scenario.py scripts/verify/verify.py ./
ENTRYPOINT ["python", "-u", "verify.py"]
