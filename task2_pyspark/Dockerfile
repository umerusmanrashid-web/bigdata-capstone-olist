# Same image as the Week 2 lab pack (local Spark + JupyterLab), plus pandas/matplotlib for charts.
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.3 jupyterlab==4.2.5 pandas==2.2.3 matplotlib==3.9.2
WORKDIR /work
EXPOSE 8888 4040
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root"]
