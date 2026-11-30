FROM python:3.11-slim
RUN pip install --no-cache-dir "moto[server]" boto3 fastapi uvicorn
COPY server.py /server.py
CMD ["python", "/server.py"]
