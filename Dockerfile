FROM python:3.11

# Copy your Dagster project. You may need to replace the filepath depending on your project structure
COPY . /platform-analytics/

# This makes sure that logs show up immediately instead of being buffered
ENV PYTHONUNBUFFERED=1

RUN pip install --upgrade pip

# Install dagster and any other dependencies your project requires
RUN \
    pip install \
        dagster \
        dagster-postgres \
        dagster-k8s \
        # add any other dependencies here
        pandas


WORKDIR /platform-analytics/

# Expose the port that your Dagster instance will run on
EXPOSE 80