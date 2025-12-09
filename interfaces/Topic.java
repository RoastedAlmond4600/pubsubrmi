package interfaces;
public class Topic implements java.io.Serializable {
    private static long GID = 0;
    private long id;
    private static final long serialVersionUID = 1L;
    private final String name;

    public Topic(String name) {
        this.id = GID++;
        this.name = name;
    }

    public String getName() {
        return this.name;
    }

    public long getId() {
        return this.id; 
    }

    @Override
    public String toString() {
        return getName();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (obj == null || getClass() != obj.getClass()) return false;
        Topic topic = (Topic) obj;
        return id == topic.id; 
    }

    @Override
    public int hashCode() {
        return this.id == 0 ? 0 : Long.hashCode(this.id);
    }
}