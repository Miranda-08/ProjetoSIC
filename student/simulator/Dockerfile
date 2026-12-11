FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY scenario.py simulator.py ./
ENTRYPOINT ["python", "-u", "simulator.py"]
