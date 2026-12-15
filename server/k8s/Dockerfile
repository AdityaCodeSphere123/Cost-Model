# Executor image for the Spark-on-Kubernetes profiling runs (built by build-image.sh, not by hand).
#
# Base: the official Spark image (Scala 2.12, Java 17) of the same version as the driver's jars (build-image.sh passes BASE).
# Its /opt/spark/jars is replaced by the driver's own jars (the bundle's spark-jars/, i.e. Spark plus the libraries
# Wayang needs) and the Kubernetes jars of the base image, so driver and executors run the very same classes.
# Wayang's jars and the profiler classes are NOT in the image: the pods mount them from the host at the same paths
# (spark.executor.extraClassPath, run-k8s.sh).
ARG BASE=docker.io/apache/spark:3.5.7-scala2.12-java17-ubuntu
FROM ${BASE}
USER root
RUN rm -rf /opt/spark/jars && mkdir -p /opt/spark/jars
COPY jars/ /opt/spark/jars/
# run-k8s.sh runs the pods as the host user (pod template), so files they write on the host belong to that user.
USER 185
