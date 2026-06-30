FROM registry.cn-beijing.aliyuncs.com/jxh_ns/openjdk:8u102-jdk

MAINTAINER Jiangxuhui

USER root

COPY target/*.jar  /midware/app

RUN chmod -R 777 /midware/app

WORKDIR /midware/app
ENTRYPOINT ["sh", "-c", "java -Dendpoints=\"$ENDPOINTS\" -Dtopic=\"$TOPIC\" -DConsumptionThreadCount=\"$ConsumptionThreadCount\" -jar rocketmq-jmeter-plugin-jar-with-dependencies.jar"]