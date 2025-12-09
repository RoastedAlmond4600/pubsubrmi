package interfaces;
import java.util.List;
import java.util.Set;
import java.rmi.RemoteException;
import java.rmi.Remote;

public interface PublisherInterface extends Remote {
    List<ChannelInterface> discoverChannels() throws RemoteException;
    void register(Topic topic) throws RemoteException;
    void publish(Message message) throws RemoteException; // Publish a message to a specific topic
    void unregister(Topic topic) throws RemoteException;
    Set<ChannelInterface> getRegisteredChannels() throws RemoteException; // Get the topics the publisher is registered to
    long getId() throws RemoteException;
}