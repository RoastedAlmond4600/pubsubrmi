package test;
import interfaces.*;
import impl.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Order;

import java.rmi.RemoteException;

import static org.junit.Assert.*;

import java.util.List;

@Order(2)
public class LookupAccessTest {
    static ChannelManager channelManager; 
    static int port = 1099;
    @BeforeAll
    public static void init() throws InterruptedException {
        // Code to run once before all tests
        Thread.sleep(500);
        System.out.println("Starting LookupAccessTest tests...");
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
    public void testPublisherDiscovery() throws RemoteException{
        System.out.println("\n== testPublisherDiscovery ==");
        // Test the discovery of channels
        Topic topicA = new Topic("topicA");
        Topic topicB = new Topic("topicB");
        Topic topicC = new Topic("topicC");
        Topic topicD = new Topic("topicD");
        Topic topicE = new Topic("topicE");
        Publisher publisher = new Publisher(channelManager);
        List<ChannelInterface> availableChannels = publisher.discoverChannels();
        assertEquals(0, availableChannels.size());
        // Create channels
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        ChannelInterface channelTopicB = channelManager.createChannel(topicB);
        ChannelInterface channelTopicC = channelManager.createChannel(topicC);
        ChannelInterface channelTopicD = channelManager.createChannel(topicD);
        ChannelInterface channelTopicE = channelManager.createChannel(topicE);
        availableChannels = publisher.discoverChannels();
        assertEquals(5, availableChannels.size());
        // Publisher can register to channels uncovered with discoverChannels method.
        for (ChannelInterface channel : availableChannels) {
            publisher.register(channel);
        }
        // Test unregistering
        publisher.unregister(topicD);
        assertEquals(1, channelTopicA.getPublishers().size());
        assertEquals(1, channelTopicB.getPublishers().size());
        assertEquals(1, channelTopicC.getPublishers().size());
        assertEquals(0, channelTopicD.getPublishers().size());
        assertEquals(1, channelTopicE.getPublishers().size());
    }

    @Test
    public void testSubscriberDiscovery() throws RemoteException {
        System.out.println("\n== testSubscriberDiscovery ==");
        // Test the registration of publishers to channels
        Topic topicA = new Topic("topicA");
        Topic topicB = new Topic("topicB");
        Topic topicC = new Topic("TopicC");
        Subscriber subscriber = new Subscriber(channelManager);
        ChannelInterface channelTopicA = channelManager.createChannel(topicA);
        ChannelInterface channelTopicB = channelManager.createChannel(topicB);
        ChannelInterface channelTopicC = channelManager.createChannel(topicC);
        List<ChannelInterface> availableChannels = subscriber.discoverChannels();
        assertEquals(3, availableChannels.size());
        for (ChannelInterface channel : availableChannels) {
            subscriber.register(channel);
        }
        assertEquals(1, channelTopicA.getSubscribers().size());
        assertEquals(1, channelTopicB.getSubscribers().size());
        assertEquals(1, channelTopicC.getSubscribers().size());

        subscriber.unregisterAll();

        assertEquals(0, channelTopicA.getSubscribers().size());
        assertEquals(0, channelTopicB.getSubscribers().size());
        assertEquals(0, channelTopicC.getSubscribers().size());
    }
    
}
