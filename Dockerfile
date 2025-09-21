FROM python:3.8

# Allow statements and log messages to immediately appear in the Knative logs
ENV PYTHONUNBUFFERED True

# Copy local code to the container image.
ENV APP_HOME /app
WORKDIR $APP_HOME
COPY . ./

# ENV GOOGLE_APPLICATION_CREDENTIALS=${GOOGLE_APPLICATION_CREDENTIALS:-/app/arbitrage.json}

RUN python -m pip install -r requirements.txt
RUN cd exchanges && python -m pip install -e .

WORKDIR ./deployer
ENTRYPOINT ["python", "deployer.py"]