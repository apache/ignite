#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Start from Alpine Linux image
FROM alpine:3.24

# Settings
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV PATH=$JAVA_HOME/bin:$PATH
ENV IGNITE_HOME=/opt/ignite/apache-ignite
WORKDIR /opt/ignite

# Install Java 17 (JRE headless) and missing software
RUN apk --no-cache add \
        openjdk17-jre-headless \
        bash

# Copy main binary archive
COPY apache-ignite* apache-ignite

# Copy sh files and set permission
COPY run.sh $IGNITE_HOME/

# Create unprivileged user with pinned ids (1000:1000, stable across image updates and
# matching the typical first host user) and grant it the ownership of the distribution
RUN addgroup -g 1000 -S ignite && \
    adduser -S -u 1000 -G ignite ignite && \
    chown -R ignite:ignite ${IGNITE_HOME} && \
    chmod 750 ${IGNITE_HOME} && \
    chmod 770 ${IGNITE_HOME}/libs && \
    chmod 555 $IGNITE_HOME/run.sh

# Run as unprivileged user
USER ignite

# Entry point
CMD ["/bin/bash", "-c", "exec $IGNITE_HOME/run.sh"]

# Container port exposure
EXPOSE 11211 47100 47500 49112 10800 8080

