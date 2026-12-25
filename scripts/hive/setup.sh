#!/bin/bash
# Runs while the image is built. Prepares what the services need to start.
set -eux

# The configuration of each mode, joined from the files with properties in /conf.
# XInclude can't do this, Hadoop doesn't allow it with impersonation.
function write_conf() {
    local file=$1
    shift
    mkdir -p "$(dirname "$file")"
    (echo "<configuration>"; cat "$@"; echo "</configuration>") > "$file"
}
cd /conf
for mode in binary-kerberos http-kerberos; do
    write_conf $mode/core-site.xml core-kerberos.xml
    write_conf $mode/hive-site.xml hive-common.xml hive-kerberos.xml hive-$mode.xml
done
write_conf binary-none/core-site.xml core-none.xml
write_conf binary-none/hive-site.xml hive-common.xml hive-binary-none.xml
cd /

# KDC database and keytabs
mkdir -p /var/keytabs
kdb5_util -P changeme create -s
for principal in hive/hs2 HTTP/hs2 whoever/hs2 hive/hm; do
    kadmin.local -q "addprinc -randkey $principal.example.com"
    kadmin.local -q "ktadd -k /var/keytabs/hdfs.keytab $principal.example.com"
done

# Certificate for TLS, for the server (jks) and for the tests (pem)
keytool -genkey -alias hs2.example.com -keyalg rsa -keysize 2048 -validity 3650 \
    -dname "CN=hs2.example.com" -keystore /var/keytabs/hive.jks -storepass changeme -keypass changeme
keytool -importkeystore -srckeystore /var/keytabs/hive.jks -srcstorepass changeme \
    -destkeystore /tmp/hive.p12 -deststoretype PKCS12 -deststorepass changeme
openssl pkcs12 -in /tmp/hive.p12 -out /var/keytabs/client.cer.pem -clcerts -nokeys -passin pass:changeme
openssl pkcs12 -in /tmp/hive.p12 -out /var/keytabs/client.cer.key -nocerts -nodes -passin pass:changeme
rm /tmp/hive.p12
chown -R hdfs /var/keytabs

# Metastore schema
mkdir -p /hive/tmp
chown hdfs /hive/tmp
HADOOP_CONF_DIR=/conf/binary-none HIVE_CONF_DIR=/conf/binary-none \
    runuser -u hdfs -- /hive/bin/schematool -dbType derby -initSchema
