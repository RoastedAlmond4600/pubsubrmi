package interfaces;
import java.util.Queue;
import java.util.Set;
import java.rmi.Remote;
import java.rmi.RemoteException;

public interface ChannelInterface extends Remote {
    // Subscriber methods.
    void registerSubscriber(SubscriberInterface subscriber) throws RemoteException; // Register a subscriber for a specific topic
    void unregisterSubscriber(SubscriberInterface subscriber) throws RemoteException; // Unregister a subscriber from a specific topic
    Set<SubscriberInterface> getSubscribers() throws RemoteException; // Get a list of subscribers for a specific topic
    // Publisher methods.
    void registerPublisher(PublisherInterface publisher) throws RemoteException;
    void unregisterPublisher(PublisherInterface publisher) throws RemoteException;
    Set<PublisherInterface> getPublishers() throws RemoteException; // Get a list of all publishers
    // Message methods.
    void forwardMessages() throws RemoteException; // Forward a message to a specific subscriber
    void addMessage(Message message) throws RemoteException; // Add a message to the internal holding queue for a specific topic
    Queue<Message> getMessageQueue() throws RemoteException; // Retrieve messages for a specific topic
    void growMessageQueue(int capacity) throws RemoteException;
    void shrinkMessageQueue() throws RemoteException;
    // Channel methods.
    Topic getChannelTopic() throws RemoteException; // Get a list of all available topics
    void shutdown() throws RemoteException; // Shutdown the channel
}
