Apache Ignite Docker module
===========================
Apache Ignite Docker module provides Dockerfile and accompanying files for building docker image.


Build image
===========
1) Build Apache Ignite binary archive as described in DEVNOTES.txt.

2) Goto Apache Ignite's Docker module directory

        cd deliveries/docker/apache-ignite/{arm64|s390x|x86_64}

3) Copy Apache Ignite's binary archive to Docker module directory

        cp -rfv ../../../../target/bin/apache-ignite-*.zip .

4) Unpack Apache Ignite's binary archive and remove the archive so it does not get into the build context

        unzip apache-ignite-*.zip && rm apache-ignite-*.zip

5) Copy the startup script from the parent directory

        cp ../run.sh .

6) Build docker image

        docker build . -t apacheignite/ignite[:<version>]

   Prepared image will be available issuing `docker images` command

7) Build ARM64 and s390x docker images on x64 hardware

ARM64 and s390x images can be built in their directories on x64 hardware with `docker buildx`.

   - Install `docker buildx` plugin and QEMU handlers for non-native architectures

        docker buildx install
        sudo docker run --privileged --rm tonistiigi/binfmt --install arm64
        sudo docker run --privileged --rm tonistiigi/binfmt --install s390x

   - In the arm64 (or s390x) directory, build and push the image (currently no way to push separately from build)

        docker buildx build . -t apacheignite/ignite:<version>-arm64 -t apacheignite/ignite:latest-arm64 --push --platform linux/arm64
        docker buildx build . -t apacheignite/ignite:<version>-s390x -t apacheignite/ignite:latest-s390x --push --platform linux/s390x


Run image
=========

The image runs as the unprivileged `ignite` user, so Ignite writes only to the distribution
directory (`work/`, `libs/`). If you mount host directories into the container, make sure they
are writable by that user, e.g.:

        sudo chown -R $(docker run --rm apacheignite/ignite:<version> id -u ignite):$(docker run --rm apacheignite/ignite:<version> id -g ignite) <host-dir>