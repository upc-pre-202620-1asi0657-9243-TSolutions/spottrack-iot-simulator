FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    NO_COLOR=1 \
    SIMULATOR_HOST=0.0.0.0 \
    SIMULATOR_PORT=5000

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY simulator/ simulator/

RUN useradd --create-home --uid 10001 simulator
USER simulator

# the API binds to 0.0.0.0 inside the container; publish it only on the host's loopback
# (docker run -p 127.0.0.1:5000:5000), it has no authentication
EXPOSE 5000

CMD ["python", "simulator/cli.py", "serve"]
