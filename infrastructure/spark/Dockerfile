FROM apache/spark:3.5.5-python3

USER root

ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262

RUN test -f \
    "/opt/spark/jars/hadoop-client-api-${HADOOP_VERSION}.jar" \
    && test -f \
    "/opt/spark/jars/hadoop-client-runtime-${HADOOP_VERSION}.jar"

RUN python3 -c "\
import urllib.request; \
base = 'https://repo.maven.apache.org/maven2'; \
hadoop = '${HADOOP_VERSION}'; \
aws = '${AWS_SDK_VERSION}'; \
jars = [ \
    (f'org/apache/hadoop/hadoop-aws/{hadoop}/hadoop-aws-{hadoop}.jar', \
     f'hadoop-aws-{hadoop}.jar'), \
    (f'com/amazonaws/aws-java-sdk-bundle/{aws}/aws-java-sdk-bundle-{aws}.jar', \
     f'aws-java-sdk-bundle-{aws}.jar') \
]; \
[urllib.request.urlretrieve( \
    f'{base}/{path}', \
    f'/opt/spark/jars/{name}' \
) for path, name in jars]"

RUN chmod 644 /opt/spark/jars/hadoop-aws-*.jar \
    /opt/spark/jars/aws-java-sdk-bundle-*.jar

RUN python3 -m pip install --no-cache-dir pytest==8.3.5

WORKDIR /workspace

ENV SPARK_HOME=/opt/spark
ENV PYTHONUNBUFFERED=1

ENV PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

RUN python3 -c "import pyspark; import py4j; print('PySpark:', pyspark.__version__); print('Py4J:', py4j.__version__)"

USER 185

ENTRYPOINT []