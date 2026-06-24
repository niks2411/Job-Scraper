FROM python:3.11

WORKDIR /platform-analytics

# Copy your Dagster project. You may need to replace the filepath depending on your project structure
COPY . /platform-analytics/

# Ensure Python can import from /platform-analytics/src
ENV PYTHONPATH="/platform-analytics/src:${PYTHONPATH}"

# This makes sure that logs show up immediately instead of being buffered
ENV PYTHONUNBUFFERED=1

RUN pip install --upgrade pip

# Install dagster and any other dependencies your project requires
RUN \
    pip install \
        dagster \
        dagster-postgres \
        dagster-k8s \
        google-api-python-client \
        google-api-python-client \
        pytrends \
        pandas \
        beautifulsoup4 \
        python-dotenv


# Expose the port that your Dagster instance will run on
EXPOSE 80