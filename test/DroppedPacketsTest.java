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

public class DroppedPacketsTest {
    static ChannelManager channelManager;
    static int port = 1099;
    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting DroppedPacketsTest tests...");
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
    public void testDroppedMessages() throws RemoteException {
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        // Leave only messageQueue 0
        channelTopicA.shrinkMessageQueue();
        Message[] messagePool = new Message[10];
        for (int i = 0; i < messagePool.length; ++i) {
            messagePool[i] = new Message(topicA, ("Some Message " + i).getBytes());
        }
        Publisher publisher = new Publisher(channelManager);
        publisher.register(topicA);

        for (int i = 0; i < messagePool.length; ++i) {
            publisher.publish(messagePool[i]);
        }

        assertEquals(10, ((Channel)channelTopicA).getMessageQueue(0).size());
        // Publish will forward messages currently in message queue 0 and then add the message here.
        publisher.publish(new Message(topicA, "Extra message".getBytes()));
        assertEquals(1, ((Channel)channelTopicA).getMessageQueue().size());

        channelTopicA.forwardMessages();
    }
}
