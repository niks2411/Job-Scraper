#!/bin/bash

BITBUCKET_REPO_SLUG="platform-analytics"
BITBUCKET_BRANCH="master"
BITBUCKET_BUILD_NUMBER=$(git rev-list --count HEAD)

docker login -u manpreetbedi -p BEDI_9225
docker build . --tag=manpreetbedi/dark-knight:$BITBUCKET_REPO_SLUG-$BITBUCKET_BRANCH-$BITBUCKET_BUILD_NUMBER
docker push manpreetbedi/dark-knight:$BITBUCKET_REPO_SLUG-$BITBUCKET_BRANCH-$BITBUCKET_BUILD_NUMBER
docker system prune -a
echo "Deploying to docker environment"
