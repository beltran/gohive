#!/bin/bash
# start.sh kdc
# start.sh metastore|hiveserver2 MODE, where MODE is binary-kerberos, http-kerberos or binary-none
set -eu

function wait_for() {
    until (echo > "/dev/tcp/$1/$2") 2>/dev/null; do sleep 0.2; done
}

if [ "$1" = "kdc" ]; then
    exec krb5kdc -n
fi

export HADOOP_CONF_DIR=/conf/$2 HIVE_CONF_DIR=/conf/$2
# The heap has to be set here, with the 256 MB that Hive has by default it runs out of memory
export HADOOP_CLIENT_OPTS="-Xmx512m -Djava.net.preferIPv4Stack=true -Dhive.root.logger=console"
export HADOOP_CLASSPATH="/tez/*:/tez/lib/*"

# When the services they depend on aren't there yet these fail, and Hive waits
# before it tries again, so start only after them.
case "$2" in *-kerberos) wait_for kerberos.example.com 88 ;; esac
if [ "$1" = "hiveserver2" ] && [ "$2" = "binary-kerberos" ]; then
    wait_for hm.example.com 9083
fi

exec runuser -u hdfs -- /hive/bin/hive --service "$1"
