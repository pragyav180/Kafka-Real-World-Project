package com.kafka.producer;





import okhttp3.sse.EventSource;
import com.launchdarkly.eventsource.background.BackgroundEventHandler;
import com.launchdarkly.eventsource.background.BackgroundEventSource;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.sse.EventSourceListener;
import okhttp3.sse.EventSources;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.util.concurrent.TimeUnit;

@Service
public class WikimediaProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(WikimediaProducer.class);
    private KafkaTemplate<String ,String> kafkaTemplate;

    public WikimediaProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage() {

        OkHttpClient client = new OkHttpClient();

        Request request = new Request.Builder()
                .url("https://stream.wikimedia.org/v2/stream/recentchange")
                .header("User-Agent", "SpringBootProducerApplication (pragyav180@gmeail.com)")
                .build();

        EventSourceListener listener = new EventSourceListener() {
            @Override
            public void onOpen(EventSource eventSource, okhttp3.Response response) {
                System.out.println("SSE opened");
            }

            @Override
            public void onEvent(
                    EventSource eventSource,
                    String id,
                    String type,
                    String data) {

                LOGGER.info("sending data >> " +data.toString());

                kafkaTemplate.send("wikimedia-recent-change", data);
            }

            @Override
            public void onFailure(
                    EventSource eventSource,
                    Throwable t,
                    okhttp3.Response response) {

                if (t != null) {
                    t.printStackTrace();
                } else {
                    System.out.println("SSE connection closed without exception");
                }

                if (response != null) {
                    System.out.println("HTTP status: " + response.code());
                }
            }
        };

        EventSources.createFactory(client).newEventSource(request, listener);
    }
}
