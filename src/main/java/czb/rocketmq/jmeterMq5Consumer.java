package czb.rocketmq;

import org.apache.jmeter.config.Arguments;
import org.apache.jmeter.protocol.java.sampler.AbstractJavaSamplerClient;
import org.apache.jmeter.protocol.java.sampler.JavaSamplerContext;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.rocketmq.client.apis.*;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.FilterExpressionType;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageId;
import org.apache.rocketmq.client.apis.message.MessageView;
//import org.slf4j.Logger;
//import org.slf4j.LoggerFactory;
//import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;

public class jmeterMq5Consumer extends AbstractJavaSamplerClient {

    private static SimpleConsumer simpleConsumer;
    private static int maxMessageNum;

    @Override
    public Arguments getDefaultParameters() {
        Arguments params = new Arguments();
        params.addArgument("ak", "rocketmq2");
        params.addArgument("sk", "12345678");
        params.addArgument("endpoint", "fake-proxy:8081");
        params.addArgument("topic", "test-topic");
        params.addArgument("consumerGroup", "test-consumer-group");
        params.addArgument("tag", "*");
        params.addArgument("maxMessageNum", "16");
        return params;
    }

    @Override
    public void setupTest(JavaSamplerContext context) {
        String endpoint = context.getParameter("endpoint");
        String ak = context.getParameter("ak");
        String sk = context.getParameter("sk");
        String topic = context.getParameter("topic");
        String consumerGroup = context.getParameter("consumerGroup");
        String tag = context.getParameter("tag");
        maxMessageNum = Integer.parseInt(context.getParameter("maxMessageNum"));
        final ClientServiceProvider provider = ClientServiceProvider.loadService();

        SessionCredentialsProvider sessionCredentialsProvider =
                new StaticSessionCredentialsProvider(ak, sk);

        ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoint)
                .setCredentialProvider(sessionCredentialsProvider)
                .build();
        Duration awaitDuration = Duration.ofSeconds(30);
        FilterExpression filterExpression = new FilterExpression(tag, FilterExpressionType.TAG);
        // In most case, you don't need to create too many consumers, singleton pattern is recommended.
        try {
            simpleConsumer = provider.newSimpleConsumerBuilder()
                    .setClientConfiguration(clientConfiguration)
                    // Set the consumer group name.
                    .setConsumerGroup(consumerGroup)
                    // set await duration for long-polling.
                    .setAwaitDuration(awaitDuration)
                    // Set the subscription for the consumer.
                    .setSubscriptionExpressions(Collections.singletonMap(topic, filterExpression))
                    .build();
        } catch (ClientException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public SampleResult runTest(JavaSamplerContext context) {
        SampleResult sr = new SampleResult();
        sr.sampleStart();

        try {
            //int maxMessageNum = 16;
            Duration invisibleDuration = Duration.ofSeconds(15);
            final List<MessageView> messages = simpleConsumer.receive(maxMessageNum, invisibleDuration);
            sr.sampleEnd();

            //System.out.println("Received {} message(s)-->" + messages.size());
            if (messages.size() > 1) {
                for (MessageView message : messages) {
                    final MessageId messageId = message.getMessageId();
                    try {
                        simpleConsumer.ack(message);
                        //System.out.println("Message is acknowledged successfully, messageId={}-->" + messageId);
                        sr.setSuccessful(true);
                        sr.setResponseData("{\"code\":200,\"msgId\":\"" + messageId + "\"}", StandardCharsets.UTF_8.name());
                    } catch (Throwable t) {
                        sr.setSuccessful(false);
                        sr.setResponseData("{\"code\":500,\"msg\":\"消费失败\",\"error\":\"" + t + "\"}", StandardCharsets.UTF_8.name());
                    }
                }
            }
            sr.setSuccessful(true);

        } catch (Exception e) {
            sr.sampleEnd();
            sr.setSuccessful(false);
            sr.setResponseData("{\"code\":501,\"msg\":\"消费异常\",\"error\":\"" + e.getMessage() + "\"}",
                    StandardCharsets.UTF_8.name());
        }

        sr.setDataType(SampleResult.TEXT);
        return sr;
    }

    @Override
    public void teardownTest(JavaSamplerContext context) {
        if (simpleConsumer != null) {
            try {
                simpleConsumer.close();
            } catch (Exception e) {
                throw new RuntimeException("Failed to close Producer", e);
            }
        }
    }

}