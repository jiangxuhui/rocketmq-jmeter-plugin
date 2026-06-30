# RocketMQ5 Jmeter Plugin

## Features
- This plugin is only effective for RocketMQ 5.0 and above versions using the proxy and gRPC protocol.
- Produce messages using the Producer method.
- Consume messages using the simpleConsumer method. There is a bug here where the consumption time cannot be accurately calculated. Contributions from experts are welcome to fix and improve this.

## Build
    mvn clean
    mvn install

## Install
- Place the generated rocketmq-jmeter-plugin-jar-with-dependencies.jar file into the ext folder of your JMeter installation directory.
- Restart JMeter.

## Run
    jmeter -n -t grpcProducer.jxm
