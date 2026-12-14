#!/bin/bash
# namenode | datanode -> run that HDFS daemon (formatting the namenode on first start);
# anything else -> run it as a command (used by hdfs-init).
set -e
case "$1" in
  namenode)
    [ -d /data/name/current ] || hdfs namenode -format -nonInteractive -force
    exec hdfs namenode ;;
  datanode)
    exec hdfs datanode ;;
  *)
    exec "$@" ;;
esac
