#!/bin/bash
# Exécute du HiveQL par Beeline.  hive.sh "SELECT ..."
docker exec sl-hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive --silent=true --outputformat="${FMT:-table}" -e "$1" 2>&1 \
  | grep -vE 'SLF4J|WARN|^$|Picked up'
