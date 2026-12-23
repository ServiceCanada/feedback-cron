FROM python:3.13-alpine

RUN addgroup -g 10001 -S monitor && adduser -u 10001 -S -G monitor monitor
WORKDIR /app
COPY feedback_monitor.py /app/feedback_monitor.py
USER 10001

ENTRYPOINT ["python", "/app/feedback_monitor.py"]
