package test;

import interfaces.*;
import impl.*;

import java.rmi.RemoteException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;

import java.util.Queue;

import static org.junit.Assert.*;

public class QueueManageTest {
    static ChannelManager channelManager;
    static int port = 1099;
    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting QueueManageTest tests...");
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
        } 
        catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    public void testFilledQueue() throws RemoteException {
        System.out.println("\n== testFilledQueue ==");
        Topic topicA = new Topic("topicA");
        channelManager.createChannel(topicA);
        ChannelInterface channelTopicA = channelManager.getChannelByName(topicA.getName());
        Publisher publisher = new Publisher(channelManager);
        publisher.register(topicA);
        Message[] messagePool = new Message[11];
        // Create messages
        for(int i = 0; i < messagePool.length; i++) {
            messagePool[i] = new Message(topicA, new String("Message " + i).getBytes());
        }
        // Publish messages
        for(int i = 0; i < messagePool.length - 1; i++) {
            publisher.publish(messagePool[i]);
        }
        // Check if the queue is full
        Queue<Message> l1Messages = ((Channel)channelTopicA).getMessageQueue(0);
        assertNotNull(l1Messages);
        for (Message message : l1Messages) {
            System.out.println("Message in queue: " + new String(message.getContent()));
        }
        // Maximum size of l1 queue is 10.
        assertEquals(10, l1Messages.size());
        // l2 queue should be empty
        Queue<Message> l2Messages = ((Channel)channelTopicA).getMessageQueue(1);
        assertNotNull(l2Messages);
        // l2 queue should be same size as l1.
        assertEquals(10, l2Messages.size());
        // message should be sent to l2 queue
        publisher.publish(messagePool[messagePool.length - 1]);
        assertEquals(11, l2Messages.size());

        channelTopicA.forwardMessages();
        assertEquals(0, l1Messages.size());
        assertEquals(0, l2Messages.size());
    }

    @Test
    public void testGrownQueue() throws RemoteException {
        System.out.println("\n== testGrownQueue ==");
        Topic topicA = new Topic("topicA");
        channelManager.createChannel(topicA);
        ChannelInterface channelTopicA = channelManager.getChannelByName(topicA.getName());
        Publisher publisher = new Publisher(channelManager);
        publisher.register(topicA);
        Message[] messagePool = new Message[100];
        // Create messages
        for(int i = 0; i < messagePool.length; i++) {
            messagePool[i] = new Message(topicA, new String("Message " + i).getBytes());
        }
        // Publish messages
        for(int i = 0; i < messagePool.length; i++) {
            publisher.publish(messagePool[i]);
        }

        channelTopicA.growMessageQueue(10);
        publisher.publish(new Message(topicA, "yeet".getBytes()));

        assertEquals(10, ((Channel)channelTopicA).getMessageQueue(0).size());
        assertEquals(100, ((Channel)channelTopicA).getMessageQueue(1).size());
        assertEquals(1, ((Channel)channelTopicA).getMessageQueue(2).size());
    }
    
    @Test
    public void testShrinkQueue() throws RemoteException {
        System.out.println("\n== testShrinkQueue ==");
        Topic topicA = new Topic("topicA");
        channelManager.createChannel(topicA);
        ChannelInterface channelTopicA = channelManager.getChannelByName(topicA.getName());
        channelTopicA.growMessageQueue(10);
        assertNotNull(((Channel)channelTopicA).getMessageQueue(2));
        channelTopicA.shrinkMessageQueue();
        assertNull(((Channel)channelTopicA).getMessageQueue(2));
    }
}
