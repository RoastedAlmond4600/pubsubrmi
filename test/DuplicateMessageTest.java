package test;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import java.rmi.RemoteException;

import impl.*;
import interfaces.*;
import exceptions.*;

import java.util.Queue;

import static org.junit.Assert.*;

public class DuplicateMessageTest {
    static ChannelManager channelManager;
    static int port = 1099;
    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting R10 tests...");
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
    public void testDuplicateMessageDetection() throws RemoteException {
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        Publisher publisher = new Publisher(channelManager);
        publisher.register(topicA);

        Message originalMessage = new Message(topicA, "Some Message".getBytes());
        Message duplicateMessage = originalMessage;

        publisher.publish(originalMessage);
        publisher.publish(duplicateMessage);


        channelTopicA.forwardMessages();
    }
}
