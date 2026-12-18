FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY brizlabs_bridge.py .

EXPOSE 1883 8088
CMD ["python", "-u", "brizlabs_bridge.py"]
