FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /work
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY osc.py /usr/local/bin/osc
COPY s3_demo.py /usr/local/share/s3_demo.py
RUN chmod +x /usr/local/bin/osc
# Stays running so commands can be sent with: docker compose exec client osc ...
CMD ["sleep", "infinity"]
