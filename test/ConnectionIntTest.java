package test;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import java.rmi.RemoteException;

import impl.*;
import interfaces.*;

import static org.junit.Assert.*;

public class ConnectionIntTest {
    static ChannelManager channelManager;
    static int port = 1099;

    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting ConnectionIntTest tests...");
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
    public void testPublisherRegistrationInterrupt() throws RemoteException, InterruptedException {
        System.out.println("\n== testPublisherRegistrationInterrupt ==");
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        // Simulate a temporary network fault
        channelManager.removeChannel(channelTopicA);
        PublisherInterface publisher = new Publisher(channelManager);
        
        Thread restoreThread = new Thread(() -> {
            try {
                System.out.println("Restoring channel...");
                Thread.sleep(8000);
                channelManager.createChannel(topicA);
                System.out.println("Restored channel");
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });
        long startTime = System.currentTimeMillis();
        restoreThread.start();
        publisher.register(topicA);
        long endTime = System.currentTimeMillis();
        restoreThread.join();
        assertTrue("Publisher registration retries due to network faults", endTime - startTime >= 5000);

        startTime = System.currentTimeMillis();
        publisher.register(topicA);
        endTime = System.currentTimeMillis();
        assertTrue("Publisher registration for non-faulty channel", endTime - startTime < 5000);
    }

    @Test
    public void testSubscriberRegistrationInterrupt() throws RemoteException, InterruptedException {
        System.out.println("\n== testSubscriberRegistrationInterrupt ==");
        Topic topicA = new Topic("topicA");
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        // Simulate a network fault
        channelManager.removeChannel(channelTopicA);
        SubscriberInterface subscriber = new Subscriber(channelManager);
        
        Thread restoreThread = new Thread(() -> {
            try {
                System.out.println("Restoring channel...");
                Thread.sleep(8000);
                channelManager.createChannel(topicA);
                System.out.println("Restored channel");
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        long startTime = System.currentTimeMillis();
        restoreThread.start();
        subscriber.register(topicA);
        long endTime = System.currentTimeMillis();
        restoreThread.join();
        assertTrue("Subscriber registration retries due to network faults", endTime - startTime >= 5000);

        startTime = System.currentTimeMillis();
        subscriber.register(topicA);
        endTime = System.currentTimeMillis();
        assertTrue("Subscriber registration for non-faulty channel", endTime - startTime < 5000);
    }

}
