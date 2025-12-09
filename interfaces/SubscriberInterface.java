package interfaces;
import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.List;
import java.util.Set;
public interface SubscriberInterface extends Remote {
    List<ChannelInterface> discoverChannels() throws RemoteException; // Discover channels
    void register(Topic topic) throws RemoteException;
    boolean readyToConsume() throws RemoteException; // Check if the subscriber is ready to consume messages
    void consume(Message message) throws RemoteException; // Consume a message
    void unregister(Topic topic) throws RemoteException;
    Set<ChannelInterface> getSubscribedChannels() throws RemoteException; // Get the topics the subscriber is subscribed to
    long getId() throws RemoteException; // Get the ID of the subscriber
}