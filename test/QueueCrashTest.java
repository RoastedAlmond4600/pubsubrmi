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

public class QueueCrashTest {
    static ChannelManager channelManager;
    static int port = 1099;
    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting QueueCrashTest tests...");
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
    public void testCrashingQueue() throws RemoteException, InterruptedException {
        System.out.println("\n== testCrashingQueue ==");
        // Want to copy 
        Topic topicA = new Topic("topicA");
        channelManager.createChannel(topicA);
        ChannelInterface channelTopicA = channelManager.getChannelByName(topicA.getName());
        PublisherInterface publisher = new Publisher(channelManager);
        publisher.register(topicA);

        Message[] messagePool = new Message[11];
        for (int i = 0; i < messagePool.length; i++) {
            messagePool[i] = new Message(topicA, new String("Message " + i).getBytes());
        }
        for (int i = 0; i < messagePool.length; i++) {
            channelTopicA.addMessage(messagePool[i]);
        }
        // Simulate a crash of the L1 queue
        Queue<Message> l1MessageQueue = channelTopicA.getMessageQueue(); 
        l1MessageQueue = null;
        assertNull(l1MessageQueue);
        // l2 keeps a copy of the messages which can be fallen back on in case of a crash of l1.
        Queue<Message> l2MessageQueue = ((Channel)channelTopicA).getMessageQueue(1);
        assertNotNull(l2MessageQueue);
        assertEquals(11, l2MessageQueue.size());
        channelTopicA.forwardMessages(); 
        assertEquals(0, l2MessageQueue.size());
        l1MessageQueue = channelTopicA.getMessageQueue();
    }
}
