package test;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import java.rmi.RemoteException;

import impl.*;
import interfaces.*;

import java.util.Queue;

import static org.junit.Assert.*;

public class ConsumerCrashTest {
    static ChannelManager channelManager;
    static int port = 1099;
    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting ConsumerCrashTest tests...");
        channelManager = new ChannelManager("localhost", port);
    }
    @BeforeEach
    public void setUp() {
        // Setup code to initialize the RMI registry and create channels
        try {
            channelManager.cleanup();
        } catch (Exception e) {
            e.printStackTrace();
        }
    } 
    @AfterEach
    public void cleanUp() {
        // Code to clean up after each test
        try {
            channelManager.cleanup();
            System.out.println("RMI registry unbound");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testCrashingConsumer() throws RemoteException, InterruptedException {
        System.out.println("\n== testCrashingConsumer ==");
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        // Simulate a network fault
        PublisherInterface publisher = new Publisher(channelManager);
        publisher.register(topicA);
        publisher.publish(new Message(topicA, "Hello World".getBytes()));

        Subscriber subscriber = new Subscriber(channelManager, topicA);
        subscriber.setCrashOut(true); // Will raise an exception when consume() is called.
        // Regular message queue has 1 message, failed list has 0
        assertEquals(1, ((Channel)channelTopicA).getAvailableMessageQueue().size());
        assertEquals(0, ((Channel)channelTopicA).getFailedMessages().size());
        channelTopicA.forwardMessages();
        Thread.sleep(100);
        // Since subscriber crashed out, failed messages will contain that one message.
        assertEquals(1, ((Channel)channelTopicA).getFailedMessages().size());
        Thread.sleep(1000);
        subscriber.setCrashOut(false);
        // Forward the messages inside the failed list.
        ((Channel)channelTopicA).forwardFailedMessages();
        assertEquals(0, ((Channel)channelTopicA).getAvailableMessageQueue().size());
        assertEquals(0, ((Channel)channelTopicA).getFailedMessages().size());
    }
}
