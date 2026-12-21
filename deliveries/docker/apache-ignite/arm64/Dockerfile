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

# Start from Ubuntu Noble Linux image (Java 17 JRE headless is installed below)
FROM ubuntu:24.04

# Settings
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV IGNITE_HOME=/opt/ignite/apache-ignite
ENV PATH=${IGNITE_HOME}/bin:$JAVA_HOME/bin:$PATH
ENV LANG=C.UTF-8 LC_ALL=C.UTF-8
WORKDIR /opt/ignite

# wget is used by run.sh for EXTERNAL_LIBS
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless wget ca-certificates && \
    ln -sn "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" /usr/lib/jvm/java-17-openjdk && \
    test -x "${JAVA_HOME}/bin/java" && \
    apt-get -y autoremove && apt-get clean && \
    rm -rf /var/lib/apt/lists/*

RUN groupadd -g 1001 --system ignite && \
    useradd -u 1001 --system --gid ignite --home-dir ${IGNITE_HOME} ignite

COPY --chown=ignite:ignite apache-ignite* apache-ignite/

COPY --chown=ignite:ignite run.sh ${IGNITE_HOME}/

RUN chmod 755 ${IGNITE_HOME} && \
    chmod 755 ${IGNITE_HOME}/libs && \
    chmod 555 ${IGNITE_HOME}/run.sh

USER ignite

# Entry point
CMD ["/bin/bash", "-c", "exec ${IGNITE_HOME}/run.sh"]

# Container port exposure
EXPOSE 11211 47100 47500 49112 10800 8080
