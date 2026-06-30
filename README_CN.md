# RocketMQ5 Jmeter Plugin

## Features
- 此插件只针对rocketmq 5.0以上版本且为proxy,grpc协议生效
- 生产消息,使用Producer方法
- 消费消息,使用simpleConsumer方法，这里有bug,无法精确计算消费的时间，欢迎大神进行修改补充

## Build
    mvn clean
    mvn install

## Install
- 将生成的rocketmq-jmeter-plugin-jar-with-dependencies.jar放置到jmeter安装目录的ext文件夹
- 重启jmeter

## Run
    jmeter -n -t grpcProducer.jxm