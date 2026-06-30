package czb.rocketmq;

import org.apache.jmeter.config.Arguments;
import org.apache.jmeter.protocol.java.sampler.AbstractJavaSamplerClient;
import org.apache.jmeter.protocol.java.sampler.JavaSamplerContext;
import org.apache.jmeter.samplers.SampleResult;
import org.apache.rocketmq.client.apis.*;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.ProducerBuilder;
import org.apache.rocketmq.client.apis.producer.SendReceipt;

import java.nio.charset.StandardCharsets;

public class jmeterMq5Producer extends AbstractJavaSamplerClient {

    private static Producer producer;
    private static Message fixedMessage;

    @Override
    public Arguments getDefaultParameters() {
        Arguments params = new Arguments();
        params.addArgument("ak", "rocketmq2");
        params.addArgument("sk", "12345678");
        params.addArgument("endpoint", "fake-proxy:8081");
        params.addArgument("topic", "test-topic");
        params.addArgument("body", "this_is_body_which_you_want_to_send");

        return params;
    }

    @Override
    public void setupTest(JavaSamplerContext context) {
        String endpoint = context.getParameter("endpoint");
        String ak = context.getParameter("ak");
        String sk = context.getParameter("sk");
        String topic = context.getParameter("topic");
        String body = context.getParameter("body");
        byte[] FIXED_BODY = body.getBytes(StandardCharsets.UTF_8);

        ClientServiceProvider provider = ClientServiceProvider.loadService();
        SessionCredentialsProvider credentialsProvider =
                new StaticSessionCredentialsProvider(ak, sk);
        ClientConfiguration clientConfiguration = ClientConfiguration.newBuilder()
                .setEndpoints(endpoint)
                .setCredentialProvider(credentialsProvider)
                .build();

        ProducerBuilder builder = provider.newProducerBuilder()
                .setClientConfiguration(clientConfiguration)
                .setTopics(topic);
        try {
            producer = builder.build();
        } catch (ClientException e) {
            throw new RuntimeException(e);
        }

        // 构建固定消息（只构建一次，后续复用）
        fixedMessage = provider.newMessageBuilder()
                .setTopic(topic)
                // .setTag("yourTag")   // 如有需要可取消注释
                // .setKeys("yourKey")
                .setBody(FIXED_BODY)
                .build();
    }

    @Override
    public SampleResult runTest(JavaSamplerContext context) {
        SampleResult sr = new SampleResult();
        sr.sampleStart();

        try {
            // 直接发送固定消息，不新建任何对象
            SendReceipt sendResult = producer.send(fixedMessage);
            sr.sampleEnd();

            if (sendResult.getMessageId() != null) {
                sr.setSuccessful(true);
                sr.setResponseData("{\"code\":200,\"msgId\":\"" + sendResult.getMessageId() + "\"}",
                        StandardCharsets.UTF_8.name());
            } else {
                sr.setSuccessful(false);
                sr.setResponseData("{\"code\":500,\"msg\":\"发送失败\",\"error\":\"" + sendResult + "\"}",
                        StandardCharsets.UTF_8.name());
            }
        } catch (Exception e) {
            sr.sampleEnd();
            sr.setSuccessful(false);
            sr.setResponseData("{\"code\":501,\"msg\":\"发送异常\",\"error\":\"" + e.getMessage() + "\"}",
                    StandardCharsets.UTF_8.name());
        }

        sr.setDataType(SampleResult.TEXT);
        return sr;
    }

    @Override
    public void teardownTest(JavaSamplerContext context) {
        if (producer != null) {
            try {
                producer.close();
            } catch (Exception e) {
                throw new RuntimeException("Failed to close Producer", e);
            }
        }
    }
}