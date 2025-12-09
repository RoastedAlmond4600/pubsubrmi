package interfaces;
import java.io.Serializable;
public class Message implements Serializable {
    private static long GID = 0;
    private long id;
    private Topic topic;
    private byte[] payload;
    private static final long serialVersionUID = 1L;
    private long timestamp;
    private long publisher;

    public Message(long publisher, Topic topic, byte[] payload) {
        this.publisher = publisher;
        this.id = GID++;
        this.payload = payload;
        this.topic = topic;
        this.timestamp = System.currentTimeMillis();
    }
    public Message(Topic topic, byte[] payload) {
        this(0, topic, payload);
    }
    public Message(Topic topic) {
        this(topic, new byte[0]);
    }

    public long getPublisher() {
        return this.publisher;
    }

    public void setPublisher(long publisher) {
        this.publisher = publisher;
    }

    public long getId() {
        return this.id;
    }

    public byte[] getContent() {
        return this.payload;
    }

    public Topic getTopic() {
        return this.topic;
    }

    public long timestamp() {
        return this.timestamp;
    }

    @Override
    public String toString() {
        return "Message {" +
                "id=" + id +
                ", publisher='" + publisher + '\'' +
                ", topic=" + topic +
                ", payload=" + new String(payload) +
                ", timestamp=" + timestamp +
                '}';
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        Message message = (Message) obj;
        return this.id == message.id && topic.equals(message.topic);
    }

    @Override
    public int hashCode() {
        return this.id == 0 ? 0 : Long.hashCode(this.id);
    }
}