# Hive, its metastore and a Kerberos KDC for the integration tests, ready to start.
# Everything that doesn't change between runs is done here: downloads, the KDC
# database, the keytabs, the certificates and the metastore schema.
# The keys in this image are only for tests.

# CentOS 7 because its krb5 still accepts the encryption types in create_krbconf.sh.
FROM centos:7 AS base
RUN sed -i -e 's/^mirrorlist/#mirrorlist/' \
           -e 's|^#* *baseurl=http://mirror.centos.org|baseurl=http://vault.centos.org|' /etc/yum.repos.d/*.repo \
    && yum -y install krb5-server krb5-workstation java-1.8.0-openjdk-headless which openssl \
    && yum clean all && rm -rf /var/cache/yum

FROM base AS download
ARG HADOOP_VERSION=2.10.2
ARG HADOOP_SHA256=c61038cf1a8844636121e06724ef5d2ca7ff831fc1abeb88cb2670b0869f132a
ARG HIVE_VERSION=3.1.3
ARG HIVE_SHA256=0c9b6a6359a7341b6029cc9347435ee7b379f93846f779d710b13f795b54bb16
ARG TEZ_VERSION=0.9.2
ARG TEZ_SHA256=cb9d4c02f8b918d258981cbc239e56e074b6fda8c3f7226adc36f96560407035
# downloads.apache.org is faster but only has current releases, the archive has all of them
ARG MIRRORS="https://downloads.apache.org https://archive.apache.org/dist"
COPY fetch.sh /
RUN bash /fetch.sh hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz $HADOOP_SHA256 /hadoop \
        --exclude=*/share/doc --exclude=*/sources --exclude=*-tests.jar \
        --exclude=*/share/hadoop/httpfs --exclude=*/share/hadoop/kms --exclude=*/share/hadoop/tools
RUN bash /fetch.sh hive/hive-$HIVE_VERSION/apache-hive-$HIVE_VERSION-bin.tar.gz $HIVE_SHA256 /hive
RUN bash /fetch.sh tez/$TEZ_VERSION/apache-tez-$TEZ_VERSION-bin.tar.gz $TEZ_SHA256 /tez \
        --exclude=*/share

FROM base
RUN useradd -u 1098 hdfs && useradd hive && usermod -a -G hdfs hive
COPY --from=download --chown=hdfs:hdfs /hadoop /hadoop
COPY --from=download --chown=hdfs:hdfs /hive /hive
COPY --from=download --chown=hdfs:hdfs /tez /tez
ENV JAVA_HOME=/usr/lib/jvm/jre-1.8.0-openjdk \
    HADOOP_HOME=/hadoop HIVE_HOME=/hive \
    PATH=/hive/bin:/hadoop/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
COPY krb5.conf /etc/krb5.conf
COPY conf /conf
COPY setup.sh start.sh /
RUN bash /setup.sh
ENTRYPOINT ["bash", "/start.sh"]
